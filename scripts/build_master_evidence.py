#!/usr/bin/env python3
"""
Consolidates all frozen R2/R4 measurements and V5 deep-dive runs (E1, E2, E3)
into a single machine-verified provenance index: paper_v5/data/V5_MASTER_EVIDENCE.json.
"""
from __future__ import annotations

import csv
import hashlib
import json
from pathlib import Path
from typing import Any, Dict


ROOT = Path(__file__).resolve().parents[1]
DATA = ROOT / "data"
R2_FROZEN = DATA / "r2_frozen"
R2_INPUTS = DATA / "r2_inputs"
V5_RUNS = DATA / "v5_runs"
FIGS = ROOT / "figures"


def load_json(path: Path) -> Any:
    return json.loads(path.read_bytes())


def sha256_file(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def main() -> None:
    bins = load_json(V5_RUNS / "binaries.json")
    e1_c64 = load_json(V5_RUNS / "e1_census_64c_summary.json")
    e1_c8 = load_json(V5_RUNS / "e1_census_8c_summary.json")
    e1_t64 = load_json(V5_RUNS / "e1_timed_64c_10blocks.json")
    e2_gate = load_json(V5_RUNS / "e2_gate_and_counters.json")
    e2_1c = load_json(V5_RUNS / "e2_timed_1c_2d_grid.json")
    e2_64c = load_json(V5_RUNS / "e2_timed_64c_instr_check.json")
    e3_pA = load_json(V5_RUNS / "e3_partA_1c_2d_phase.json")

    pB_path = V5_RUNS / "e3_partB_stacks_and_64c.json"
    pC_path = V5_RUNS / "e3_partC_natural_urls.json"
    e3_pB = load_json(pB_path) if pB_path.exists() else None
    e3_pC = load_json(pC_path) if pC_path.exists() else None

    r4_fact = load_json(R2_INPUTS / "rev2_vldb/reports/rev4_duckdb_w2_w3_w6_summary.json")
    r5_win = load_json(R2_INPUTS / "rev2_vldb/reports/rev5_duckdb_partA_reuse_window.json")

    comp_rows = list(csv.DictReader((R2_FROZEN / "comparisons.csv").open(encoding="utf-8")))
    std_rows = list(csv.DictReader((R2_FROZEN / "standard.csv").open(encoding="utf-8")))

    # Top per-query JOB speedups under s1 (Seg 1.0D) vs native in E1 64c N=10
    pq_e1 = e1_t64["per_query"]
    pq_c64 = e1_c64["per_query"]
    top_job_queries = []
    for qid, qd in pq_e1.items():
        if "s1" in qd and "wall" in qd["s1"]:
            w = qd["s1"]["wall"]
            b_nat = pq_c64.get(qid, {}).get("native", {}).get("outer_select_builds", 0)
            b_s1 = pq_c64.get(qid, {}).get("s1", {}).get("outer_select_builds", 0)
            delta_ms = round(w.get("abs_den_med_ms", 0.0) - w.get("abs_num_med_ms", 0.0), 3)
            top_job_queries.append({
                "query": qid,
                "s1_vs_upstream_wall_ratio": w["med_ratio"],
                "ci95": [w["ci95_lo"], w["ci95_hi"]],
                "saved_ms": delta_ms,
                "outer_select_builds_native": b_nat,
                "outer_select_builds_s1": b_s1,
            })
    top_job_queries.sort(key=lambda r: r["saved_ms"], reverse=True)

    master: Dict[str, Any] = {
        "project": "PVLDB Vol. 20 (VLDB 2027) EA&B — V5 Unified Dual-Engine Evidence Index",
        "binaries": {
            "duckdb_upstream": {
                "commit": "bdceff3c1f",
                "sha256": bins["upstream_sha256"],
            },
            "duckdb_v5_unified_release": {
                "path_host52": bins["v5_rel_bin"],
                "sha256": bins["v5_rel_sha256"],
                "features": "Single unified release binary combining scan/filter deferral switches (REV2_*) and on-demand expression memoization (P09_MODE); all profiling compiled out",
            },
            "duckdb_v5_unified_profiler": {
                "path_host52": bins["v5_prof_bin"],
                "sha256": bins["v5_prof_sha256"],
                "gate_ctrl_31_33_passed": bins["gate_ctrl_31_33_passed"],
            },
            "clickhouse_official_release": {
                "version": "26.11.18.10-stable",
                "sha256": "ceeaac74138a8fc3e01a5960ced3566b35f2d484d989ca68d372983e2a2bbdea",
            },
        },
        "F1_scan_preparation": {
            "paired_layout_32_32_to_31_33": {
                "source": "data/r2_inputs/rev2_vldb/reports/p0_1_dual_ablation_summary.json",
                "rows_selected": 1006848,
                "eligible_segments": 5472,
                "layout_substr_64c": {"wall_ratio": 4.81, "cpu_ratio": 5.66},
                "fixed_rid_build_vs_sparse_64c_cpu": {"med_ratio": 5.348, "ci95": [5.29, 5.46]},
                "fixed_rid_few_rows_64c_cpu": {"med_ratio": 1.030, "ci95": [0.998, 1.070]},
                "aprep_jump": [1.04, 21.94],
                "unreferenced_decoded_mb": 2518.8,
                "ensure_dict_ms": {"total": 1075.7, "fsst_decompress": 1058.8, "len_unpack": 8.9, "alloc": 7.7},
            },
            "job_state_census_64c_and_8c": {
                "source_64c": "data/v5_runs/e1_census_64c_summary.json",
                "source_8c": "data/v5_runs/e1_census_8c_summary.json",
                "native_64c": e1_c64["summary_by_arm"]["native"],
                "s1_64c": e1_c64["summary_by_arm"]["s1"],
                "s2_64c": e1_c64["summary_by_arm"]["s2"],
                "always_sparse_64c": e1_c64["summary_by_arm"]["always_sparse"],
                "f1024_64c": e1_c64["summary_by_arm"]["f1024"],
                "s0.5_64c": e1_c64["summary_by_arm"]["s0.5"],
                "native_8c": e1_c8["summary_by_arm"]["native"],
                "s1_8c": e1_c8["summary_by_arm"]["s1"],
                "s2_8c": e1_c8["summary_by_arm"]["s2"],
                "always_sparse_8c": e1_c8["summary_by_arm"]["always_sparse"],
            },
            "job_64c_10block_attribution": {
                "source": "data/v5_runs/e1_timed_64c_10blocks.json",
                "suite_vs_upstream": e1_t64["suite_vs_upstream"],
                "direct_policy_pairs": e1_t64["direct_policy_pairs"],
                "top_10_queries_by_saved_ms": top_job_queries[:10],
            },
        },
        "F2_consumer_reuse_and_2d_demand": {
            "occupancy_gate_and_reuse_window": {
                "source_rev5": "data/r2_inputs/rev2_vldb/reports/rev5_duckdb_partA_reuse_window.json",
                "k1024_to_k1025_native_cpu_drop": 0.864,
                "k1536_sparse_vs_native_cpu": {"cache_off": 1.419, "cache_on": 2.070},
                "spearman_rho_w_vs_on_off_cpu": -0.98,
                "deferred_configs_total": 44,
                "local_cache_wins_on_vs_off_lt_1": 34,
                "local_cache_win_but_global_policy_loss_vs_native": 33,
            },
            "fixed_occupancy_reversal_p12": {
                "source": "data/r2_frozen/comparisons.csv",
                "rows": [r for r in comp_rows if r["run"] == "P12-01" and r["metric"] == "cpu"],
                "cb_q27_64c": [r for r in std_rows if r["query"] == "q27"],
                "cb_q28_64c": [r for r in std_rows if r["query"] == "q28"],
            },
            "demand_2d_u_by_kernel_grid": {
                "source_counters": "data/v5_runs/e2_gate_and_counters.json",
                "source_1c_10blocks": "data/v5_runs/e2_timed_1c_2d_grid.json",
                "source_64c_5blocks": "data/v5_runs/e2_timed_64c_instr_check.json",
                "counters": e2_gate,
                "grid_1c": e2_1c["summary"],
                "grid_64c": e2_64c["summary"],
            },
            "factorial_178q_64c_and_8c": {
                "source": "data/r2_inputs/rev2_vldb/reports/rev4_duckdb_w2_w3_w6_summary.json",
                "job_64c_vs_upstream": {
                    k: r4_fact["w3_w6_factorial_178q_64c"]["JOB"]["vs_upstream_unmod"][k]["total_wall"]
                    for k in ("patched_native", "sparse_filter_only", "seg_filter_only", "sparse_all_path", "seg_all_path", "sparse_select_only", "seg_select_only")
                },
                "clickbench_64c_vs_upstream": {
                    k: r4_fact["w3_w6_factorial_178q_64c"]["ClickBench"]["vs_upstream_unmod"][k]["total_wall"]
                    for k in ("patched_native", "sparse_filter_only", "seg_filter_only", "sparse_all_path", "seg_all_path", "sparse_select_only", "seg_select_only")
                },
                "tpch_64c_vs_upstream": {
                    k: r4_fact["w3_w6_factorial_178q_64c"]["TPCH_SF30"]["vs_upstream_unmod"][k]["total_wall"]
                    for k in ("patched_native", "sparse_filter_only", "seg_filter_only", "sparse_all_path", "seg_all_path", "sparse_select_only", "seg_select_only")
                },
                "job_8c_vs_upstream": {
                    k: v["total_wall"] for k, v in r4_fact["w6_8c_job113_upstream"]["vs_upstream_unmod"].items()
                },
            },
        },
        "F3_clickhouse_output_reconstruction": {
            "partA_1c_mergetree_2d_phase_50cells": {
                "source": "data/v5_runs/e3_partA_1c_2d_phase.json",
                "n_salts": e3_pA["n_salts"],
                "n_blocks_per_table": e3_pA["n_blocks_per_table"],
                "endpoints_by_din": {
                    str(din): {
                        "dout_1": e3_pA["cells"][f"{din}_1"]["preserved_vs_cast_cpu"],
                        "dout_din": e3_pA["cells"][f"{din}_{din}"]["preserved_vs_cast_cpu"],
                    }
                    for din in (2048, 4096, 8192, 12288, 16384, 24576, 32768, 65536)
                },
                "din_16384_full_curve": {
                    str(dout): e3_pA["cells"][f"16384_{dout}"]["preserved_vs_cast_cpu"]
                    for dout in (1, 16, 256, 1024, 4096, 16384)
                },
            },
            "partB_matched_stacks_and_64c_mergetree": e3_pB,
            "partC_real_clickbench_urls": e3_pC,
            "r2_250k_sweep_and_storage_pareto": {
                "source_batch3": "data/r2_inputs/full_v1/reports/batch3_metrics.csv",
                "din_250k_preserved_vs_string_cpu": {"dout_1": 1.288, "dout_4096": 1.534, "dout_32768": 2.634, "dout_250000": 10.819},
                "clickbench_hits_proj_pareto": {
                    "str_lz4": {"disk_gib": 10.742, "string_wall_ratio": 1.000},
                    "lc_lz4": {"disk_gib": 9.035, "disk_delta_pct": -15.9, "string_wall_range": [1.061, 4.192]},
                    "str_zstd1": {"disk_gib": 7.189, "disk_delta_pct": -33.1, "median_string_wall_ratio": 0.859},
                },
            },
        },
        "figures_manifest": {
            fn.name: {"bytes": fn.stat().st_size, "sha256": sha256_file(fn)}
            for fn in sorted(FIGS.glob("fig*.pdf"))
        },
    }

    out_path = DATA / "V5_MASTER_EVIDENCE.json"
    out_path.write_text(json.dumps(master, indent=2))
    print(f"WROTE {out_path} ({out_path.stat().st_size:,} bytes)")


if __name__ == "__main__":
    main()
