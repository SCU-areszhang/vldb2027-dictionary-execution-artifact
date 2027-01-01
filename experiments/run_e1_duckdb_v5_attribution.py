#!/usr/bin/env python3
"""
V5 Experiment E1 (host52):
1. Check the unified profiler built by scripts/build_duckdb_v5.sh with the
   fixed-(31,33) control, including P04_STATE_PATH and P06_SELECT.
2. Run full 113-query JOB action & per-state waste census at BOTH 64 cores and 8 cores across:
   `native`, `f1024`, `s0.5`, `s1` (alpha=1), `s2` (alpha=2), `always_sparse`, verifying exact result parity vs upstream.
3. Run N=10 randomized launch blocks at 64 cores on unified `duckdb_v5_rel` vs unmodified `upstream`
   to pair per-query wall/CPU savings directly with 64c outer-selection build reductions and avoided wasted bytes.
"""
import csv
import hashlib
import json
import math
import os
import random
import re
import shutil
import statistics as st
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(os.environ.get("VLDB_ARTIFACT_ROOT", "/root/phase0_memsnap/vldb_paper"))
FULL_V1 = ROOT / "full_v1"
V5_ROOT = ROOT / "v5_runs"
BIN_DIR = V5_ROOT / "bin"
WORK_DIR = V5_ROOT / "E1_job_attribution"
JOB_INPUTS = Path(__file__).resolve().parents[1] / "data/job_inputs"
SHM_ROOT = Path(os.environ.get("VLDB_ARTIFACT_SHM", "/dev/shm/vldb_paper"))

UPSTREAM_BIN = Path(os.environ.get("VLDB_DUCKDB_UPSTREAM_BIN", str(FULL_V1 / "builds/duckdb_bdceff3c_rel/duckdb")))
IMDB_DB = Path(os.environ.get("VLDB_JOB_DB", str(SHM_ROOT / "rev2_vldb/imdb_v69.duckdb")))
CTRL_DB = Path(os.environ.get("VLDB_CONTROL_DB", str(SHM_ROOT / "full_v1/e05_ctrl.duckdb")))

STATE_FIELDS = [
    "is_dict_fsst", "is_sparse_eligible", "built_dict", "build_site",
    "saw_le32", "saw_gt32", "dict_count", "segment_rows",
    "rows_accessed", "distinct_accessed", "ensure_decoded_entries",
    "sparse_decoded_entries", "wasted_ensure_entries",
    "ensure_decoded_bytes", "wasted_ensure_bytes",
    "sparse_copy_vectors", "dict_vector_emits", "ns_ensure_total"
]

ARMS = {
    "upstream": {},
    "native": {
        "REV2_FILTER_NATIVE": "1",
        "REV2_FEW_ROWS_CUTOFF": "32",
        "REV2_POLICY": "native",
    },
    "f1024": {
        "REV2_FILTER_NATIVE": "1",
        "REV2_FEW_ROWS_CUTOFF": "32",
        "REV2_POLICY": "cutoff",
        "REV2_SPARSE_CUTOFF": "1024",
    },
    "s0.5": {
        "REV2_FILTER_NATIVE": "1",
        "REV2_FEW_ROWS_CUTOFF": "32",
        "REV2_POLICY": "segment_aware",
        "REV2_SEG_ALPHA": "0.5",
    },
    "s1": {
        "REV2_FILTER_NATIVE": "1",
        "REV2_FEW_ROWS_CUTOFF": "32",
        "REV2_POLICY": "segment_aware",
        "REV2_SEG_ALPHA": "1",
    },
    "s2": {
        "REV2_FILTER_NATIVE": "1",
        "REV2_FEW_ROWS_CUTOFF": "32",
        "REV2_POLICY": "segment_aware",
        "REV2_SEG_ALPHA": "2",
    },
    "always_sparse": {
        "REV2_FILTER_NATIVE": "1",
        "REV2_FEW_ROWS_CUTOFF": "32",
        "REV2_POLICY": "always_sparse",
    },
}


def sha256(p: Path) -> str:
    h = hashlib.sha256()
    with p.open("rb") as f:
        for chunk in iter(lambda: f.read(1048576), b""):
            h.update(chunk)
    return h.hexdigest()


def verify_unified_binaries() -> dict:
    WORK_DIR.mkdir(parents=True, exist_ok=True)
    rel_dst = BIN_DIR / "duckdb_v5_rel"
    prof_dst = BIN_DIR / "duckdb_v5_prof"
    for path in (UPSTREAM_BIN, rel_dst, prof_dst, CTRL_DB):
        if not path.is_file():
            raise FileNotFoundError(f"{path}: run Tier 2 and configure VLDB_CONTROL_DB before the E1 gate")

    # Positive control for the P04 state and P06 outer-selection profilers.
    gate_dir = WORK_DIR / "gate_check"
    if gate_dir.exists():
        shutil.rmtree(gate_dir)
    gate_dir.mkdir(parents=True)

    for arm_name, expected_builds in [("native", 5472), ("always_sparse", 0)]:
        p04_f = gate_dir / f"ctrl_{arm_name}_state.csv"
        p06_f = gate_dir / f"ctrl_{arm_name}_outer.csv"
        prof_f = gate_dir / f"ctrl_{arm_name}_prof.json"
        env = {k: v for k, v in os.environ.items() if not k.startswith(("REV2_", "P09_", "P04_", "P06_"))}
        env.update(ARMS[arm_name])
        env.update(
            P04_STATE_PATH=str(p04_f),
            P06_SELECT=str(p06_f),
            REV2_PROF_OUT=str(prof_f),
            HOME=str(gate_dir),
            TMPDIR=str(gate_dir),
        )
        sql = "SET threads=8; SELECT count(*), sum(ascii(substr(s,40,1))+ascii(substr(s,120,1))) FROM e05_sparse_eligible WHERE sel_pair_31_33=1;"
        r = subprocess.run(
            ["numactl", "--physcpubind=0-7", "--membind=0", str(prof_dst), "-readonly", str(CTRL_DB), "-batch", "-bail", "-json", "-c", sql],
            env=env, capture_output=True, text=True, check=True, timeout=45
        )
        obj = json.loads(r.stdout)
        assert list(map(str, obj[0].values())) == ["1006848", "142197562"], obj
        outer_rows = [list(map(int, ln.split(","))) for ln in p06_f.read_text().splitlines() if ln.strip()]
        outer_builds = sum(v[5] for v in outer_rows)
        assert outer_builds == expected_builds, (arm_name, outer_builds, expected_builds)
        state_rows = [list(map(int, ln.split(","))) for ln in p04_f.read_text().splitlines() if ln.strip()]
        pf = json.loads(prof_f.read_bytes())
        assert len(state_rows) == pf["segments_total"]

    info = {
        "upstream_bin": str(UPSTREAM_BIN),
        "upstream_sha256": sha256(UPSTREAM_BIN),
        "v5_rel_bin": str(rel_dst),
        "v5_rel_sha256": sha256(rel_dst),
        "v5_prof_bin": str(prof_dst),
        "v5_prof_sha256": sha256(prof_dst),
        "gate_ctrl_31_33_passed": True,
    }
    (WORK_DIR / "binaries.json").write_text(json.dumps(info, indent=2))
    print("GATE_OK:", json.dumps(info, indent=2), flush=True)
    return info


def run_job_action_and_state_census(threads: int, physcpubind: str) -> dict:
    sql_map = json.loads((JOB_INPUTS / "queries.json").read_bytes())
    ref_digests = json.loads((JOB_INPUTS / "upstream_digests.json").read_bytes())
    qnames = sorted(sql_map.keys())
    assert len(qnames) == 113

    prof_bin = BIN_DIR / "duckdb_v5_prof"
    out_dir = WORK_DIR / f"census_{threads}c"
    out_dir.mkdir(parents=True, exist_ok=True)
    summary_path = WORK_DIR / f"e1_census_{threads}c_summary.json"
    if summary_path.exists():
        print(f"Resuming existing census summary: {summary_path}", flush=True)
        return json.loads(summary_path.read_bytes())

    test_arms = ["native", "f1024", "s0.5", "s1", "s2", "always_sparse"]
    mem_lim = "64GiB" if threads >= 64 else "16GiB"

    per_arm_summary = {}
    per_query_records = {q: {} for q in qnames}

    t0 = time.monotonic()
    for arm in test_arms:
        arm_dir = out_dir / arm
        arm_dir.mkdir(parents=True, exist_ok=True)

        tot_states = tot_elig_states = tot_elig_builds = 0
        tot_outer_calls = tot_outer_reqs = tot_outer_builds = 0
        tot_outer_inner_scan = tot_outer_inner_sel = 0
        tot_wasted_bytes = tot_ensure_bytes = 0
        tot_ensure_ns = 0
        max_cum_over_d = 0.0
        queries_with_outer_builds = 0

        # Contingency counts for eligible builds: crossed vs non-crossed at 80%, 90%, 95% unused thresholds
        contingency = {
            "u80": {"cross_high": 0, "cross_low": 0, "nocross_high": 0, "nocross_low": 0},
            "u90": {"cross_high": 0, "cross_low": 0, "nocross_high": 0, "nocross_low": 0},
            "u95": {"cross_high": 0, "cross_low": 0, "nocross_high": 0, "nocross_low": 0},
        }
        unused_fracs_all_elig_builds = []

        for q in qnames:
            p04_f = arm_dir / f"{q}_state.csv"
            p06_f = arm_dir / f"{q}_outer.csv"
            prof_f = arm_dir / f"{q}_prof.json"
            for f in (p04_f, p06_f, prof_f):
                if f.exists():
                    f.unlink()

            env = {k: v for k, v in os.environ.items() if not k.startswith(("REV2_", "P09_", "P04_", "P06_"))}
            env.update(ARMS[arm])
            env.update(
                P04_STATE_PATH=str(p04_f),
                P06_SELECT=str(p06_f),
                REV2_PROF_OUT=str(prof_f),
                HOME=str(arm_dir),
                TMPDIR=str(arm_dir),
            )
            stmt = f"SET threads={threads}; SET memory_limit='{mem_lim}'; SET max_temp_directory_size='0B'; " + sql_map[q]
            cmd = [
                "numactl", f"--physcpubind={physcpubind}", "--membind=0",
                str(prof_bin), "-readonly", str(IMDB_DB), "-batch", "-bail", "-json", "-c", stmt
            ]
            res = subprocess.run(cmd, env=env, capture_output=True, text=True, check=True, timeout=90)
            assert not res.stderr, (arm, q, res.stderr[:300])
            obj = json.loads(res.stdout)
            digest = hashlib.sha256(json.dumps(obj, sort_keys=True).encode()).hexdigest()
            assert digest == ref_digests[q], f"Result mismatch on {arm} {q}"

            pf = json.loads(prof_f.read_bytes())
            s_rows = [list(map(int, ln.split(","))) for ln in p04_f.read_text().splitlines() if ln.strip()] if p04_f.exists() else []
            o_rows = [list(map(int, ln.split(","))) for ln in p06_f.read_text().splitlines() if ln.strip()] if p06_f.exists() else []

            assert len(s_rows) == pf["segments_total"], (arm, q, len(s_rows), pf["segments_total"])

            q_outer_calls = len(o_rows)
            q_outer_reqs = sum(v[4] for v in o_rows)
            q_outer_builds = sum(v[5] for v in o_rows)
            q_outer_inner_scan = sum(1 for v in o_rows if v[5] and v[6] == 1)
            q_outer_inner_sel = sum(1 for v in o_rows if v[5] and v[6] == 2)
            q_max_ratio = max(((v[1] + v[2]) / v[0] for v in o_rows if v[0] > 0), default=0.0)
            if q_outer_builds > 0:
                queries_with_outer_builds += 1
            if q_max_ratio > max_cum_over_d:
                max_cum_over_d = q_max_ratio

            q_elig_builds = 0
            q_high90 = 0
            q_high90_nocross = 0
            q_elig_ensure_ns = 0
            for sr in s_rows:
                # 0:is_dict_fsst, 1:is_sparse_eligible, 2:built_dict, 3:build_site,
                # 4:saw_le32, 5:saw_gt32, 6:dict_count, 7:segment_rows,
                # 8:rows_accessed, 9:distinct_accessed, 10:ensure_decoded_entries,
                # 11:sparse_decoded_entries, 12:wasted_ensure_entries,
                # 13:ensure_decoded_bytes, 14:wasted_ensure_bytes,
                # 15:sparse_copy_vectors, 16:dict_vector_emits, 17:ns_ensure_total
                if sr[1] == 1 and sr[2] == 1:
                    q_elig_builds += 1
                    q_elig_ensure_ns += sr[17]
                    ens_ent = sr[10]
                    wast_ent = sr[12]
                    ufrac = (wast_ent / ens_ent) if ens_ent > 0 else 0.0
                    unused_fracs_all_elig_builds.append(ufrac)
                    crossed = (sr[4] == 1 and sr[5] == 1)
                    for tag, thr in [("u80", 0.80), ("u90", 0.90), ("u95", 0.95)]:
                        is_high = ufrac >= thr
                        if crossed and is_high:
                            contingency[tag]["cross_high"] += 1
                        elif crossed and not is_high:
                            contingency[tag]["cross_low"] += 1
                        elif (not crossed) and is_high:
                            contingency[tag]["nocross_high"] += 1
                        else:
                            contingency[tag]["nocross_low"] += 1
                    if ufrac >= 0.90:
                        q_high90 += 1
                        if not crossed:
                            q_high90_nocross += 1

            assert q_elig_builds == pf["segments_built_eligible"]

            tot_states += pf["segments_total"]
            tot_elig_states += pf["segments_sparse_eligible"]
            tot_elig_builds += q_elig_builds
            tot_outer_calls += q_outer_calls
            tot_outer_reqs += q_outer_reqs
            tot_outer_builds += q_outer_builds
            tot_outer_inner_scan += q_outer_inner_scan
            tot_outer_inner_sel += q_outer_inner_sel
            tot_wasted_bytes += pf["wasted_ensure_bytes"]
            tot_ensure_bytes += pf["ensure_decoded_bytes"]
            tot_ensure_ns += q_elig_ensure_ns

            per_query_records[q][arm] = {
                "states_total": pf["segments_total"],
                "states_eligible": pf["segments_sparse_eligible"],
                "elig_builds": q_elig_builds,
                "builds_from_scan": pf["builds_from_scan"],
                "builds_from_select": pf["builds_from_select"],
                "builds_from_filter": pf["builds_from_filter"],
                "outer_select_unbuilt_calls": q_outer_calls,
                "outer_select_requests": q_outer_reqs,
                "outer_select_builds": q_outer_builds,
                "outer_select_tagged_scan": q_outer_inner_scan,
                "outer_select_tagged_select": q_outer_inner_sel,
                "max_cum_rows_over_D": round(q_max_ratio, 4),
                "wasted_ensure_bytes": pf["wasted_ensure_bytes"],
                "ensure_decoded_bytes": pf["ensure_decoded_bytes"],
                "high90_unused_builds": q_high90,
                "high90_unused_nocross": q_high90_nocross,
                "elig_ensure_ms": round(q_elig_ensure_ns / 1e6, 3),
            }
            # Remove bulky per-query state CSVs for non-native arms to keep disk tidy
            if arm != "native":
                if p04_f.exists():
                    p04_f.unlink()

        per_arm_summary[arm] = {
            "threads": threads,
            "states_total": tot_states,
            "states_eligible": tot_elig_states,
            "elig_builds": tot_elig_builds,
            "outer_select_unbuilt_calls": tot_outer_calls,
            "outer_select_requests": tot_outer_reqs,
            "outer_select_builds": tot_outer_builds,
            "outer_select_tagged_inner_scan": tot_outer_inner_scan,
            "outer_select_tagged_inner_select": tot_outer_inner_sel,
            "queries_with_outer_select_builds": queries_with_outer_builds,
            "max_cum_rows_over_D": round(max_cum_over_d, 4),
            "wasted_ensure_mib": round(tot_wasted_bytes / (1024.0 * 1024.0), 2),
            "ensure_decoded_mib": round(tot_ensure_bytes / (1024.0 * 1024.0), 2),
            "summed_elig_ensure_sec": round(tot_ensure_ns / 1e9, 3),
            "contingency": contingency,
            "unused_frac_quantiles": (
                {
                    "p25": round(float(st.quantiles(unused_fracs_all_elig_builds, n=4)[0]), 4),
                    "p50": round(float(st.median(unused_fracs_all_elig_builds)), 4),
                    "p75": round(float(st.quantiles(unused_fracs_all_elig_builds, n=4)[2]), 4),
                }
                if len(unused_fracs_all_elig_builds) >= 4 else {}
            ),
        }
        print(
            f"[{threads}c CENSUS] {arm:14s} | elig_builds={tot_elig_builds:5d} | "
            f"outer_sel_builds={tot_outer_builds:4d}/{tot_outer_calls:5d} (q={queries_with_outer_builds:2d}, max_cum/D={max_cum_over_d:.3f}) | "
            f"waste={tot_wasted_bytes/1048576:.1f} MiB ({time.monotonic()-t0:.1f}s)",
            flush=True,
        )

    payload = {
        "threads": threads,
        "physcpubind": physcpubind,
        "summary_by_arm": per_arm_summary,
        "per_query": per_query_records,
    }
    summary_path.write_text(json.dumps(payload, indent=2))
    return payload


def run_64c_paired_timing(n_blocks: int = 10, warmups: int = 1, reps: int = 2) -> dict:
    timed_path = WORK_DIR / "e1_timed_64c_10blocks.json"
    if timed_path.exists():
        print(f"Resuming existing timed summary: {timed_path}", flush=True)
        return json.loads(timed_path.read_bytes())

    sql_map = json.loads((JOB_INPUTS / "queries.json").read_bytes())
    qnames = sorted(sql_map.keys())
    rel_bin = BIN_DIR / "duckdb_v5_rel"

    timed_arms = ["upstream", "native", "f1024", "s0.5", "s1", "s2", "always_sparse"]
    timer_re = re.compile(r"Run Time \(s\):\s+real\s+([0-9.]+)\s+user\s+([0-9.]+)\s+sys\s+([0-9.]+)")

    # block_records[block][arm][q] = {"wall_ms": median, "cpu_ms": median}
    block_records = []
    raw_dir = WORK_DIR / "timed_64c_blocks"
    raw_dir.mkdir(parents=True, exist_ok=True)

    t0 = time.monotonic()
    for b in range(n_blocks):
        b_file = raw_dir / f"block_{b:02d}.json"
        if b_file.exists():
            block_records.append(json.loads(b_file.read_bytes()))
            print(f"[64c TIMED] Block {b+1}/{n_blocks} loaded from cache", flush=True)
            continue

        rng = random.Random(20270501 + b)
        arm_order = timed_arms.copy()
        rng.shuffle(arm_order)
        b_data = {}

        for arm in arm_order:
            q_order = qnames.copy()
            rng.shuffle(q_order)
            exe = UPSTREAM_BIN if arm == "upstream" else rel_bin
            env = {k: v for k, v in os.environ.items() if not k.startswith(("REV2_", "P09_", "P04_", "P06_"))}
            env.update(ARMS[arm])
            env.update(HOME=str(raw_dir), TMPDIR=str(raw_dir), OMP_NUM_THREADS="1")

            lines = ["SET threads=64; SET memory_limit='64GiB'; SET max_temp_directory_size='0B';"]
            for q in q_order:
                s = sql_map[q].strip()
                if not s.endswith(";"):
                    s += ";"
                lines.append(f".print __Q__{q}")
                for _ in range(warmups):
                    lines.append(s)
                lines.append(".timer on")
                for _ in range(reps):
                    lines.append(s)
                lines.append(".timer off")
            script = "\n".join(lines) + "\n"

            cmd = [
                "numactl", "--physcpubind=0-63", "--membind=0",
                str(exe), "-readonly", str(IMDB_DB), "-batch", "-bail", "-csv", "-noheader"
            ]
            p = subprocess.run(cmd, input=script, text=True, capture_output=True, env=env, check=True, timeout=300)
            assert not p.stderr, (b, arm, p.stderr[:300])

            chunks = p.stdout.split("__Q__")[1:]
            assert len(chunks) == len(q_order), (len(chunks), len(q_order))
            arm_q = {}
            for q, ch in zip(q_order, chunks):
                hdr, body = ch.split("\n", 1)
                assert hdr.strip() == q
                ticks = timer_re.findall(body)
                assert len(ticks) == reps, (b, arm, q, len(ticks))
                walls = [float(w) * 1000.0 for w, u, s_ in ticks]
                cpus = [(float(u) + float(s_)) * 1000.0 for w, u, s_ in ticks]
                arm_q[q] = {"wall_ms": st.median(walls), "cpu_ms": st.median(cpus)}
            b_data[arm] = arm_q

        b_file.write_text(json.dumps(b_data, indent=2))
        block_records.append(b_data)
        print(f"[64c TIMED] Block {b+1}/{n_blocks} completed ({time.monotonic()-t0:.1f}s)", flush=True)

    # Compute paired suite-total ratios and per-query paired ratios (with 10,000-resample bootstrap 95% CIs)
    boot_rng = random.Random(20270599)

    def paired_ci(nums, dens):
        ratios = [x / y for x, y in zip(nums, dens)]
        med = st.median(ratios)
        n = len(ratios)
        resamples = sorted(
            st.median([ratios[boot_rng.randrange(n)] for _ in range(n)])
            for _ in range(10000)
        )
        return {
            "med_ratio": round(med, 5),
            "ci95_lo": round(resamples[250], 5),
            "ci95_hi": round(resamples[9749], 5),
            "min_ratio": round(min(ratios), 5),
            "max_ratio": round(max(ratios), 5),
            "saved_ms_med": round(st.median([y - x for x, y in zip(nums, dens)]), 2),
            "block_ratios": [round(r, 5) for r in ratios],
        }

    suite_totals = {
        arm: {
            "wall_ms": [sum(b[arm][q]["wall_ms"] for q in qnames) for b in block_records],
            "cpu_ms": [sum(b[arm][q]["cpu_ms"] for q in qnames) for b in block_records],
        }
        for arm in timed_arms
    }

    suite_vs_upstream = {}
    suite_vs_patched_native = {}
    for arm in timed_arms:
        suite_vs_upstream[arm] = {
            "wall": paired_ci(suite_totals[arm]["wall_ms"], suite_totals["upstream"]["wall_ms"]),
            "cpu": paired_ci(suite_totals[arm]["cpu_ms"], suite_totals["upstream"]["cpu_ms"]),
            "abs_wall_med_ms": round(st.median(suite_totals[arm]["wall_ms"]), 2),
            "abs_cpu_med_ms": round(st.median(suite_totals[arm]["cpu_ms"]), 2),
        }
        suite_vs_patched_native[arm] = {
            "wall": paired_ci(suite_totals[arm]["wall_ms"], suite_totals["native"]["wall_ms"]),
            "cpu": paired_ci(suite_totals[arm]["cpu_ms"], suite_totals["native"]["cpu_ms"]),
        }

    # Direct s1 vs always_sparse, s1 vs f1024, s2 vs always_sparse
    direct_pairs = {
        "s1_vs_always_sparse_wall": paired_ci(suite_totals["s1"]["wall_ms"], suite_totals["always_sparse"]["wall_ms"]),
        "s1_vs_always_sparse_cpu": paired_ci(suite_totals["s1"]["cpu_ms"], suite_totals["always_sparse"]["cpu_ms"]),
        "s1_vs_f1024_wall": paired_ci(suite_totals["s1"]["wall_ms"], suite_totals["f1024"]["wall_ms"]),
        "s2_vs_always_sparse_wall": paired_ci(suite_totals["s2"]["wall_ms"], suite_totals["always_sparse"]["wall_ms"]),
        "s0.5_vs_s1_wall": paired_ci(suite_totals["s0.5"]["wall_ms"], suite_totals["s1"]["wall_ms"]),
    }

    per_query_timing = {}
    for q in qnames:
        up_w = [b["upstream"][q]["wall_ms"] for b in block_records]
        nat_w = [b["native"][q]["wall_ms"] for b in block_records]
        up_c = [b["upstream"][q]["cpu_ms"] for b in block_records]
        nat_c = [b["native"][q]["cpu_ms"] for b in block_records]
        per_query_timing[q] = {
            "upstream_wall_med_ms": round(st.median(up_w), 3),
            "native_wall_med_ms": round(st.median(nat_w), 3),
        }
        for arm in ["f1024", "s0.5", "s1", "s2", "always_sparse"]:
            aw = [b[arm][q]["wall_ms"] for b in block_records]
            ac = [b[arm][q]["cpu_ms"] for b in block_records]
            per_query_timing[q][arm] = {
                "vs_upstream_wall": paired_ci(aw, up_w),
                "vs_native_wall": paired_ci(aw, nat_w),
                "vs_native_cpu": paired_ci(ac, nat_c),
            }

    out = {
        "n_blocks": n_blocks,
        "warmups": warmups,
        "reps": reps,
        "suite_vs_upstream": suite_vs_upstream,
        "suite_vs_patched_native": suite_vs_patched_native,
        "direct_policy_pairs": direct_pairs,
        "per_query": per_query_timing,
    }
    timed_path.write_text(json.dumps(out, indent=2))
    print("TIMED_64C_SUMMARY:", json.dumps(suite_vs_upstream, indent=2), flush=True)
    print("DIRECT_PAIRS:", json.dumps(direct_pairs, indent=2), flush=True)
    return out


if __name__ == "__main__":
    mode = sys.argv[1] if len(sys.argv) > 1 else "all"
    if mode in ("gate", "all"):
        verify_unified_binaries()
    if mode in ("census", "all"):
        run_job_action_and_state_census(64, "0-63")
        run_job_action_and_state_census(8, "0-7")
    if mode in ("timed", "all"):
        run_64c_paired_timing(n_blocks=10, warmups=1, reps=2)
