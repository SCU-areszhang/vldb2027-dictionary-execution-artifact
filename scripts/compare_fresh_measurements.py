#!/usr/bin/env python3
"""Compare fresh V5 measurements with the archived values used in the paper."""

import argparse
import json
import math
from pathlib import Path


ARCHIVE = Path(__file__).resolve().parents[1] / "data/v5_runs"
RUN_FILES = {
    "E1": ("E1_job_attribution", ("e1_census_64c_summary", "e1_census_8c_summary", "e1_timed_64c_10blocks")),
    "E2": ("E2_demand_2d", ("e2_timed_1c_2d_grid", "e2_timed_64c_instr_check")),
    "E3": ("E3_clickhouse_2d", ("e3_partA_1c_2d_phase", "e3_partB_stacks_and_64c", "e3_partC_natural_urls")),
    "S1": ("S1_eq2_out_of_sample", ("s1_eq2_out_of_sample",)),
    "S2": ("S2_ch_natural_url_phase", ("s2_ch_natural_url_phase",)),
    "S3": ("S3_groupby_topology_perf", ("s3_groupby_topology_perf",)),
    "S4": ("S4_ch_hits_proj_attribution", ("s4_ch_hits_proj_attribution",)),
}


def read(path):
    return json.loads(path.read_bytes())


def load(results, group):
    directory, stems = RUN_FILES[group]
    return [
        (read(ARCHIVE / f"{stem}.json"), read(results / directory / f"{stem}.json"))
        for stem in stems
    ]


def require_same(label, archived, fresh):
    if archived != fresh:
        raise ValueError(f"{label}: archived {archived!r}, fresh {fresh!r}")


def compare_ratio(label, archived, fresh, count=None):
    def interval(value):
        if "ci95_lo" in value:
            return value["ci95_lo"], value["ci95_hi"]
        return value["lo"], value["hi"]

    old, new = archived["med_ratio"], fresh["med_ratio"]
    alo, ahi = interval(archived)
    flo, fhi = interval(fresh)
    if not all(math.isfinite(x) for x in (old, new, alo, ahi, flo, fhi)):
        raise ValueError(f"{label}: non-finite ratio")
    if not flo <= new <= fhi:
        raise ValueError(f"{label}: invalid interval {flo}–{fhi} around {new}")
    if count is not None:
        require_same(f"{label} paired block count", count, len(fresh["block_ratios"]))
    status = ""
    if (ahi < 1 and new >= 1) or (alo > 1 and new <= 1):
        status = "  DIRECTION CHANGED"
    elif ahi < flo or fhi < alo:
        status = "  INTERVALS DISJOINT"
    print(f"{label}: {old:.5f} [{alo:.5f}, {ahi:.5f}] -> {new:.5f} [{flo:.5f}, {fhi:.5f}]{status}")


def compare(group, results):
    experiments = load(results, group)
    if group == "E1":
        for archived, fresh in experiments[:2]:
            require_same("census query IDs", sorted(archived["per_query"]), sorted(fresh["per_query"]))
            for version, result in (("archived", archived), ("fresh", fresh)):
                summary = result["summary_by_arm"]
                native = summary["native"]
                wasted = 100 * native["wasted_ensure_mib"] / native["ensure_decoded_mib"]
                high = native["contingency"]["u90"]
                noncrossing = 100 * high["nocross_high"] / (high["nocross_high"] + high["cross_high"])
                print(f"E1 {result['threads']}c {version}: {native['elig_builds']} eligible builds, "
                      f"{wasted:.2f}% wasted, {noncrossing:.2f}% high-waste non-crossing, "
                      f"outer builds (Native / Seg(1D) / Seg(2D)) "
                      f"{native['outer_select_builds']}/{summary['s1']['outer_select_builds']}/{summary['s2']['outer_select_builds']}")
        archived, fresh = experiments[2]
        require_same("E1 timing blocks", 10, fresh["n_blocks"])
        for arm, stats in archived["suite_vs_upstream"].items():
            for metric in ("cpu", "wall"):
                compare_ratio(f"E1 {arm} {metric}", stats[metric], fresh["suite_vs_upstream"][arm][metric], 10)
    elif group == "E2":
        for archived, fresh in experiments:
            require_same("E2 timing blocks", archived["n_blocks"], fresh["n_blocks"])
            for case, row in archived["summary"].items():
                field = "demand_vs_native_cpu"
                compare_ratio(f"E2 {fresh['threads']}c {case}", row[field], fresh["summary"][case][field])
    elif group == "E3":
        for (archived, fresh), field, topology in zip(experiments, ("cells", "mergetree_64c"), (1, 64)):
            require_same(f"E3 {topology}c grid keys", sorted(archived[field]), sorted(fresh[field]))
            for cell, row in archived[field].items():
                metric = "preserved_vs_cast_cpu"
                compare_ratio(f"E3 {topology}c {cell}", row[metric], fresh[field][cell][metric], 5)
        archived, fresh = experiments[1]
        stack = fresh["stack_protocol"]
        require_same("Figure 5c CPU sampling interval (ns)", 500_000, stack["cpu_sample_period_ns"])
        require_same("Figure 5c CPU threads", 64, stack["threads"])
        require_same("Figure 5c table blocks", 512, stack["blocks"])
        require_same("Figure 5c samples per arm", 25, stack["repetitions"])
        print(f"E3 Figure 5c sampling: {stack}")
        for name, row in archived["stacks_16384"].items():
            new = fresh["stacks_16384"][name]
            print(f"E3 {name}: archived {row['total_samples']} samples, fresh {new['total_samples']} samples")
    elif group == "S1":
        archived, fresh = experiments[0]
        require_same("S1 timing blocks", archived["n_blocks"], fresh["n_blocks"])
        for name, row in archived["regimes"].items():
            metric = "observed_crossover_u_over_d_vs_native"
            print(f"S1 {name} crossover: {row['measured_out_of_sample'][metric]} -> "
                  f"{fresh['regimes'][name]['measured_out_of_sample'][metric]}")
        old_point = archived["regimes"]["OOS_D6272_HASH"]["points"]["u2048"]
        new_point = fresh["regimes"]["OOS_D6272_HASH"]["points"]["u2048"]
        compare_ratio("S1 random-hash instr U=2048", old_point["demand_vs_native_cpu"],
                      new_point["demand_vs_native_cpu"])
    elif group == "S2":
        archived, fresh = experiments[0]
        require_same("S2 timing blocks", 5, fresh["n_blocks"])
        for din, run in archived["by_din"].items():
            for topology in ("1c", "64c"):
                for case, row in run[topology].items():
                    new = fresh["by_din"][din][topology][case]
                    require_same(f"S2 {din} {topology} {case} output NDV", row["out_ndv"], new["out_ndv"])
                    compare_ratio(f"S2 {din} {topology} {case}", row["preserved_vs_cast_cpu"],
                                  new["preserved_vs_cast_cpu"], 5)
    elif group == "S3":
        archived, fresh = experiments[0]
        require_same("S3 placements", archived["topologies"], fresh["topologies"])
        for topology, run in archived["timed_10blocks"].items():
            for query, row in run.items():
                metric = "built_vs_sparse_cpu"
                compare_ratio(f"S3 {topology} {query}", row[metric],
                              fresh["timed_10blocks"][topology][query][metric], 10)
        field = "zen4_pmu_5blocks_warmup_subtracted"
        for topology, run in archived[field].items():
            metric = "instructions"
            key = "built_over_sparse_ratios"
            print(f"S3 {topology} GroupBy instruction ratio: {run['GroupBy_k33'][key][metric]} -> "
                  f"{fresh[field][topology]['GroupBy_k33'][key][metric]}")
    else:
        archived, fresh = experiments[0]
        require_same("S4 row count", archived["rows"], fresh["rows"])
        require_same("S4 timing blocks", archived["n_blocks"], fresh["n_blocks"])
        for arm, row in archived["footprints"].items():
            field = "total_comp_gib"
            print(f"S4 {arm} GiB: {row[field]} -> {fresh['footprints'][arm][field]}")
        for stage in (key for key in archived if key.startswith("stage")):
            for arm in archived[stage]["fig7_six_query_aggregates"]:
                field = "median_of_6_wall_ms"
                old, new = [row[stage]["fig7_six_query_aggregates"] for row in (archived, fresh)]
                print(f"S4 {stage} {arm}: {old[arm][field]} -> {new[arm][field]} ms "
                      f"(ratios {old[arm][field] / old['str_lz4'][field]:.3f} -> "
                      f"{new[arm][field] / new['str_lz4'][field]:.3f})")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--workspace", type=Path, required=True)
    parser.add_argument("--experiment", choices=RUN_FILES, action="append", help="Compare a selected experiment")
    args = parser.parse_args()
    for group in args.experiment or RUN_FILES:
        compare(group, args.workspace / "v5_runs")


if __name__ == "__main__":
    main()
