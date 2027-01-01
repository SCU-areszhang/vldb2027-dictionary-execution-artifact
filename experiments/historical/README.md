# Historical experiment replay

`original/` preserves the recorded experiment sources and configurations. It mirrors the original directory layout. The P01 archive includes the SQL, randomized invocation order, runtime switches, and recorded query outputs. `replay_p01.py` replays those launches and checks the query outputs and build counts before reporting the new timings.

Run from the repository root after preparing the standard Tier 2 and Tier 3 inputs. Build the scan/cache-only release and profiler used by the policy factorial.

```bash
./scripts/build_duckdb_v5.sh \
  "$VLDB_ARTIFACT_ROOT/build" "$VLDB_ARTIFACT_ROOT/v5_runs/bin" historical

export VLDB_CLICKBENCH_SOURCE="$VLDB_ARTIFACT_ROOT/inputs/ClickBench"
export VLDB_JOB_SOURCE="$VLDB_ARTIFACT_ROOT/inputs/join-order-benchmark"
export VLDB_HISTORICAL_BUILD="$VLDB_ARTIFACT_ROOT/build"
git clone https://github.com/gregrahn/join-order-benchmark.git "$VLDB_JOB_SOURCE"
git -C "$VLDB_JOB_SOURCE" checkout --detach a39603662e023e449cb2121997a5034df9e02ebf
export VLDB_TPCH_DB="$VLDB_ARTIFACT_SHM/tpch_sf30_v69.duckdb"
numactl --physcpubind=0 --membind=0 python3 scripts/prepare_tpch_input.py \
  --duckdb "$VLDB_DUCKDB_UPSTREAM_BIN" --output "$VLDB_TPCH_DB"
```

Set the ClickBench checkout to the pinned commit from the main README. Use fresh work and scratch paths for each group and run the groups serially. The launcher relocates source paths in a working copy and records the hashes of the newly built binaries in the gates. All original sources are covered by the repository's SHA-256 manifest.

```bash
for group in fixed-rids duckdb demand clickhouse prefix job-traces; do
  python3 experiments/run_historical.py "$group" \
    --work "$VLDB_ARTIFACT_ROOT/historical-$group" \
    --scratch "$VLDB_ARTIFACT_SHM/historical-$group"
done
```

| Group | Rebuilt measurements | Result location under `--work` |
|---|---|---|
| `fixed-rids` | Figure 2a–b 1-core cutoff and 64-/8-core dual ablations | `independent_runs/P01-replay`, `rev2_vldb/reports/p0_1_dual_ablation_summary.json` |
| `duckdb` | Figure 3 occupancy and reuse-window sweeps, Table 4 and Figure 6 policy factorial, Always Build contrast | `rev2_vldb/reports`, with explicit tied-top-K and multiset checks under `independent_runs/P07-01` and `P08-01` |
| `demand` | Figure 4a fixed-fill contrast and unchanged ClickBench Q27/Q28 | `independent_runs/P12-01/medians.json`, `independent_runs/P13-01/extracted.json` |
| `clickhouse` | Section 4.3 single-factor controls and Section 5.3 TPC-H clerk layout | `rev2_vldb/reports` |
| `prefix` | Section 4.2 matched-first-vector test, with a separate diagnostic executable | `independent_runs/P02a-01` and `P02b-01` |
| `job-traces` | Section 5.2 JOB state census and per-call outer-selection diagnostics | `independent_runs/P04-01` and `P06-02` |

The on-demand replay uses the unified binaries built in Tier 2. Their release path includes the original demand implementation. The 178-query factorial uses the scan/cache-only historical build. The original hash comparisons for the old executables and DB file layouts are replaced in the working copies with fingerprints of the prepared inputs and rebuilt executables. The pinned query checks and the output-equivalence gates still run against the upstream CLI.

The JOB trace scripts require an idle server and Clang 12 at `/usr/bin/clang++-12`. The trace subset used by the paper is stored in `data/job_traces/`. The archive also includes the original ClickHouse local pilot variants. E3 runs the larger MergeTree phase measurements.

Use `./reproduce_tier1.sh` to check the published point estimates against their archived measurements. When comparing fresh runs, retain the paired-block intervals and report changes in the direction or size of the effects. Thread scheduling and timing can change individual observations.
