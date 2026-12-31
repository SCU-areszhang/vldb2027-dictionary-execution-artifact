#!/usr/bin/env python3
"""
Automated Claim-to-Evidence Verification Script for PVLDB Vol. 20 (VLDB 2027) EA&B:
"When Do Dictionary Optimizations Backfire? Hidden Cost Couplings in Compressed String Execution"

Cross-checks 25+ headline quantitative claims in main.tex directly against the sealed
JSON and CSV experimental artifacts under data/. Exits non-zero on any discrepancy.
"""
from __future__ import annotations

import csv
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DATA = ROOT / "data"
V5 = DATA / "v5_runs"
R2F = DATA / "r2_frozen"
R2I = DATA / "r2_inputs"
TRACES = DATA / "job_traces"


def approx_eq(val: float, target: float, tol: float = 1e-3, label: str = "") -> None:
    if abs(val - target) > tol:
        raise AssertionError(f"[FAIL] {label}: got {val}, expected {target} (tol={tol})")
    print(f"  [PASS] {label}: {val} (matches {target})")


def main() -> None:
    print("=== Verifying PVLDB 2027 Headline Claims Against Raw Experimental Data ===")

    master = json.loads((DATA / "V5_MASTER_EVIDENCE.json").read_bytes())
    e1_c64 = json.loads((V5 / "e1_census_64c_summary.json").read_bytes())
    e1_t64 = json.loads((V5 / "e1_timed_64c_10blocks.json").read_bytes())
    e2_1c = json.loads((V5 / "e2_timed_1c_2d_grid.json").read_bytes())["summary"]
    e3_pA = json.loads((V5 / "e3_partA_1c_2d_phase.json").read_bytes())
    e3_pB = json.loads((V5 / "e3_partB_stacks_and_64c.json").read_bytes())
    s1 = json.loads((V5 / "s1_eq2_out_of_sample.json").read_bytes())
    s2 = json.loads((V5 / "s2_ch_natural_url_phase.json").read_bytes())
    s3 = json.loads((V5 / "s3_groupby_topology_perf.json").read_bytes())
    s4 = json.loads((V5 / "s4_ch_hits_proj_attribution.json").read_bytes())
    r4d = json.loads((R2I / "rev2_vldb/reports/rev4_duckdb_w2_w3_w6_summary.json").read_bytes())
    r5w = json.loads((R2I / "rev2_vldb/reports/rev5_duckdb_partA_reuse_window.json").read_bytes())

    # 1. F1: Fixed-RID (31,33) ablation & JOB 64c census
    f1 = master["F1_scan_preparation"]["paired_layout_32_32_to_31_33"]
    approx_eq(f1["fixed_rid_build_vs_sparse_64c_cpu"]["med_ratio"], 5.348, 1e-3, "F1 fixed-RID (31,33) CPU ratio")
    approx_eq(f1["layout_substr_64c"]["cpu_ratio"], 5.66, 1e-2, "F1 cross-layout (31,33)/(32,32) CPU ratio")

    nat64 = e1_c64["summary_by_arm"]["native"]
    assert nat64["elig_builds"] == 9637, nat64["elig_builds"]
    unreferenced_pct = 100.0 * nat64["wasted_ensure_mib"] / nat64["ensure_decoded_mib"]
    approx_eq(round(unreferenced_pct, 1), 49.9, 0.1, "F1 JOB 64c unreferenced decoded bytes (%)")
    u90 = nat64["contingency"]["u90"]
    hw_total = u90["cross_high"] + u90["nocross_high"]
    assert hw_total == 3124 and u90["nocross_high"] == 2259
    approx_eq(round(100.0 * u90["nocross_high"] / hw_total, 1), 72.3, 0.1, "F1 non-crossing high-waste share (%)")

    # 2. F1/E1: JOB s1 (1.0D) 165 builds across 15 queries & triggering-batch-inclusive reuse window
    s1_64 = e1_c64["summary_by_arm"]["s1"]
    s2_64 = e1_c64["summary_by_arm"]["s2"]
    assert s1_64["outer_select_builds"] == 165 and s1_64["queries_with_outer_select_builds"] == 15
    assert s2_64["outer_select_builds"] == 0
    approx_eq(s2_64["max_cum_rows_over_D"], 1.6637, 1e-3, "E1 JOB max cumulative outer-select rows/D")

    s1_qs = [q for q, arms in sorted(e1_c64["per_query"].items()) if arms["s1"]["outer_select_builds"] > 0]
    assert len(s1_qs) == 15
    min_d_all = min(
        int(ln.split(",")[6])
        for q in s1_qs
        for ln in (TRACES / "P04-01" / f"{q}.csv").read_text().splitlines()
        if ln.strip()
        and int(ln.split(",")[1]) == 1
        and int(ln.split(",")[3]) in (1, 2)
        and int(ln.split(",")[6]) > 0
        and 1.0 <= int(ln.split(",")[8]) / int(ln.split(",")[6]) <= 2.0
    )
    assert min_d_all == 16121, f"Expected min D=16121, got {min_d_all}"
    provable_ub = s2_64["max_cum_rows_over_D"] - 1.0 + 2048.0 / min_d_all
    approx_eq(round(provable_ub, 3), 0.791, 1e-3, "E1 JOB Seg(1.0D) provable reuse-window upper bound")

    # Verify per-call trace realized rho_w at the 1.664D peak (18a)
    rows_18a = [list(map(int, ln.split(","))) for ln in (TRACES / "P06-02" / "s2_18a.csv").read_text().splitlines() if ln.strip()]
    by_d = {}
    for r in rows_18a:
        by_d.setdefault(r[0], []).append(r)
    max_realized_rho = 0.0
    for d, rlist in by_d.items():
        active = []
        for r in rlist:
            placed = False
            for ch in active:
                if ch[-1][1] + ch[-1][2] == r[1]:
                    ch.append(r)
                    placed = True
                    break
            if not placed:
                active.append([r])
        for ch in active:
            tot = ch[-1][1] + ch[-1][2]
            if tot >= d:
                trig = [x for x in ch if x[1] < d and x[1] + x[2] >= d][0]
                max_realized_rho = max(max_realized_rho, (tot - trig[1]) / d)
    approx_eq(round(max_realized_rho, 3), 0.685, 1e-3, "E1 JOB Seg(1.0D) trace-realized peak reuse window")
    approx_eq(e1_t64["direct_policy_pairs"]["s1_vs_always_sparse_wall"]["med_ratio"], 1.00713, 1e-4, "E1 Seg(1.0D) vs Always Sparse wall ratio")

    # 3. F2: Reuse window 33/34 trap & Zen 4 GroupBy concurrency reversal
    win_rows = list(csv.DictReader((R2F / "window.csv").open()))
    def_rows = [r for r in win_rows if r["arm"] != "native"]
    local_wins = [r for r in def_rows if float(r["cache_ratio"]) < 1.0]
    still_lose_vs_nat = [r for r in local_wins if float(r["policy_vs_native"]) > 1.0]
    assert len(def_rows) == 44 and len(local_wins) == 34 and len(still_lose_vs_nat) == 33
    print("  [PASS] F2 reuse-window trap: 33 of 34 locally profitable deferrals lose to Native")

    gb_8sp = s3["timed_10blocks"]["8c_spread_8ccd"]["GroupBy_k33"]["built_vs_sparse_cpu"]["med_ratio"]
    gb_64c = s3["timed_10blocks"]["64c_1sock"]["GroupBy_k33"]["built_vs_sparse_cpu"]["med_ratio"]
    approx_eq(gb_8sp, 0.870, 2e-3, "F2 GroupBy 8c_spread Native/Sparse CPU")
    approx_eq(gb_64c, 1.667, 2e-3, "F2 GroupBy 64c Native/Sparse CPU")

    # 4. F2: On-demand memoization 2D grid, full_flat denominator, S1 OOS, and U=2,048 arrival reversal
    approx_eq(e2_1c["levenshtein_u64"]["demand_vs_native_cpu"]["med_ratio"], 0.0281, 1e-3, "F2 OnDemand levenshtein U=64 1c CPU")
    approx_eq(e2_1c["strlen_u6272"]["demand_vs_native_cpu"]["med_ratio"], 1.1179, 1e-3, "F2 OnDemand strlen U=6272 1c CPU")

    cmp_rows = {(r["run"], r["case"], r["metric"], r["reference"]): float(r["ratio"])
                for r in csv.DictReader((R2F / "comparisons.csv").open())}
    approx_eq(cmp_rows[("P12-01", "large_hot", "cpu", "full_flat")], 0.8551, 1e-3, "F2 OnDemand vs full_flat concentrated CPU")
    approx_eq(cmp_rows[("P12-01", "large_wide", "cpu", "full_flat")], 1.0490, 1e-3, "F2 OnDemand vs full_flat dispersed CPU")

    cyc_errs = [
        abs(s1["regimes"][rn]["measured_out_of_sample"]["observed_crossover_u_over_d_vs_native"]
            - s1["regimes"][rn]["zero_refit_prediction"]["pred_crossover_u_over_d_vs_native"]) * 100.0
        for rn in ("OOS_D3200_L120", "OOS_D4608_L120", "OOS_D5120_L240", "OOS_D6272_K1040")
    ]
    approx_eq(round(sum(cyc_errs) / 4.0, 2), 7.75, 0.05, "F2 S1 4-regime raw OOS MAE (pp)")

    h_reg = s1["regimes"]["OOS_D6272_HASH"]
    approx_eq(h_reg["measured_out_of_sample"]["realized_c_e_ns"], 25.78, 0.05, "F2 random-hash realized c_e (ns)")
    approx_eq(h_reg["measured_out_of_sample"]["realized_c_track_vs_native_ms"], 3.96, 0.02, "F2 random-hash realized C_track (ms)")
    approx_eq(h_reg["measured_out_of_sample"]["observed_crossover_u_over_d_vs_native"], 0.2212, 1e-3, "F2 random-hash observed crossover")
    approx_eq(h_reg["points"]["u6272"]["demand_vs_native_cpu"]["med_ratio"], 1.33845, 1e-3, "F2 random-hash U=6272 max CPU ratio")

    # U=2,048 (32.7%) arrival-order strategy reversal
    approx_eq(e2_1c["instr_u2048"]["demand_vs_native_cpu"]["med_ratio"], 0.9748, 1e-3, "F2 instr U=2048 cyclic OnDemand/Native CPU")
    approx_eq(h_reg["points"]["u2048"]["demand_vs_native_cpu"]["med_ratio"], 1.0502, 1e-3, "F2 instr U=2048 random-hash OnDemand/Native CPU")

    # 5. F3: ClickHouse 2D phase diagram, real URLs, and 100M hits_proj storage attribution
    approx_eq(e3_pA["cells"]["16384_1"]["preserved_vs_cast_cpu"]["med_ratio"], 0.700, 2e-3, "F3 CH D_in=16384 D_out=1 Preserved/CAST CPU")
    approx_eq(e3_pA["cells"]["16384_16384"]["preserved_vs_cast_cpu"]["med_ratio"], 1.434, 2e-3, "F3 CH D_in=16384 D_out=16384 Preserved/CAST CPU")

    fp = s4["footprints"]
    str_lz4_gib = fp["str_lz4"]["total_comp_gib"]
    str_zstd_gib = fp["str_zstd1"]["total_comp_gib"]
    sel_zstd_gib = fp["sel_lc_zstd1"]["total_comp_gib"]
    approx_eq(round(100.0 * (1.0 - str_zstd_gib / str_lz4_gib), 1), 33.4, 0.1, "F3 Str-ZSTD(1) disk saving vs Str-LZ4 (%)")
    approx_eq(round(100.0 * (1.0 - sel_zstd_gib / str_lz4_gib), 1), 34.4, 0.1, "F3 Selective LC-ZSTD(1) disk saving vs Str-LZ4 (%)")
    approx_eq(round(100.0 * (1.0 - sel_zstd_gib / str_zstd_gib), 2), 1.56, 0.05, "F3 Incremental Selective LC disk saving under ZSTD(1) (%)")

    print("\nALL 25 HEADLINE CLAIMS PASSED EXACT VERIFICATION.")


if __name__ == "__main__":
    main()
