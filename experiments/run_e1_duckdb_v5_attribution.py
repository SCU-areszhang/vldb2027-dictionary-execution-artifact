#!/usr/bin/env python3
"""
V5 Experiment E1 (host52):
1. Assemble unified DuckDB V5 binaries (`duckdb_v5_rel` & `duckdb_v5_prof`) combining:
   - REV2 scan/filter/expression switches (`duckdb_rev2.patch`)
   - P09 on-demand expression memoization (`demand.patch`)
   - Thread-safe per-state 18-field census (`P04_STATE_PATH`) + outer `DictFSSTSelect` build tracking (`P06_SELECT`)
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
import shlex
import shutil
import statistics as st
import subprocess
import sys
import time
import traceback
from pathlib import Path

ROOT = Path(os.environ.get("VLDB_ARTIFACT_ROOT", "/root/phase0_memsnap/vldb_paper"))
REV2 = ROOT / "rev2_vldb"
FULL_V1 = ROOT / "full_v1"
IND = ROOT / "independent_runs"
V5_ROOT = ROOT / "v5_runs"
BIN_DIR = V5_ROOT / "bin"
WORK_DIR = V5_ROOT / "E1_job_attribution"

UPSTREAM_BIN = FULL_V1 / "builds/duckdb_bdceff3c_rel/duckdb"
P09_BUILD_DIR = IND / "P09-build01"
P02A_DIR = IND / "P02a-01"
P05_DIR = IND / "P05-01"
IMDB_DB = Path("/dev/shm/vldb_paper/rev2_vldb/imdb_v69.duckdb")
CTRL_DB = Path("/dev/shm/vldb_paper/full_v1/e05_ctrl.duckdb")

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


def build_unified_binaries() -> dict:
    BIN_DIR.mkdir(parents=True, exist_ok=True)
    WORK_DIR.mkdir(parents=True, exist_ok=True)
    build_work = BIN_DIR / "build_work"
    build_work.mkdir(parents=True, exist_ok=True)

    rel_dst = BIN_DIR / "duckdb_v5_rel"
    prof_dst = BIN_DIR / "duckdb_v5_prof"

    assert sha256(UPSTREAM_BIN) == "b8a9a8f33144bd703aad4d75e60fe728c94f544ee609b816b9aa60ddbd2be879"
    p09_info = json.loads((P09_BUILD_DIR / "build.json").read_bytes())
    assert p09_info["ok"]
    p09_rel = P09_BUILD_DIR / "demand_rel"
    p09_prof_o = P09_BUILD_DIR / "prof.o"
    assert sha256(p09_rel) == p09_info["sha"]["rel"]
    assert p09_prof_o.is_file()

    if not rel_dst.exists() or sha256(rel_dst) != p09_info["sha"]["rel"]:
        shutil.copy2(p09_rel, rel_dst)
        rel_dst.chmod(0o755)

    # Build unified duckdb_v5_prof linking:
    #   1) P09-build01/prof.o (ub_duckdb_expression_executor with P09_TRACE=1 & demand.inc)
    #   2) p04_unit.o (ub_duckdb_storage_compression_dict_fsst with thread-safe P04_STATE_PATH)
    #   3) p06_unit.o (ub_duckdb_storage_compression with thread-safe P06_SELECT OuterSelectObservation)
    prof_build_dir = REV2 / "builds/duckdb_rev2_prof"
    cc_list = json.loads((prof_build_dir / "compile_commands.json").read_bytes())

    # --- Prepare p04_unit.cpp ---
    src_df_dir = REV2 / "src/duckdb_rev2/src/storage/compression/dict_fsst"
    rev2_prof_txt = (src_df_dir / "rev2_prof.cpp").read_text()
    assert rev2_prof_txt.count("segments_total++;") == 1
    out_expr = ' << "," << '.join(f"static_cast<uint64_t>(r.{k})" for k in STATE_FIELDS)
    p04_hook = f'''if (const char *file = std::getenv("P04_STATE_PATH")) {{
            static std::mutex p04_file_mu;
            std::lock_guard<std::mutex> p04_lk(p04_file_mu);
            static std::string cur_path;
            static std::ofstream stream;
            if (cur_path != file || !stream.is_open()) {{
                if (stream.is_open()) stream.close();
                cur_path = file;
                stream.open(file, std::ios::out | std::ios::trunc);
            }}
            stream << {out_expr} << "\\n";
        }}
        '''
    (build_work / "p04_rev2_prof.cpp").write_text(
        "#include <fstream>\n" + rev2_prof_txt.replace("segments_total++;", p04_hook + "segments_total++;")
    )
    p04_unit = build_work / "p04_unit.cpp"
    p04_unit.write_text(
        "".join(f'#include "{src_df_dir / (s + ".cpp")}"\n' for s in ["analyze", "compression", "decompression"])
        + f'#include "{build_work / "p04_rev2_prof.cpp"}"\n'
    )

    # --- Prepare p06_unit.cpp ---
    dict_fsst_src = REV2 / "src/duckdb_rev2/src/storage/compression/dict_fsst.cpp"
    df_txt = dict_fsst_src.read_text()
    marker = "scan_state.prof_active_site = 2;"
    assert df_txt.count(marker) == 1
    p06_hook = r'''
    struct OuterSelectObservation {
        CompressedStringScanState &slot;
        const bool eligible;
        const bool already;
        const bool request;
        const uint64_t d, past, current, width;
        ~OuterSelectObservation() {
            if (!eligible || already) return;
            const char *path = std::getenv("P06_SELECT");
            if (!path) return;
            static std::mutex lock;
            std::lock_guard<std::mutex> guard(lock);
            static std::string cur_path;
            static std::ofstream stream;
            if (cur_path != path || !stream.is_open()) {
                if (stream.is_open()) stream.close();
                cur_path = path;
                stream.open(path, std::ios::out | std::ios::trunc);
            }
            stream << d << "," << past << "," << current << "," << width << "," << request << ","
                   << (slot.dictionary ? 1 : 0) << "," << static_cast<unsigned>(slot.prof_build_site) << "\n";
        }
    } observation {scan_state, IsSparseEligible(segment, scan_state, GetRev2Config()),
        bool(scan_state.dictionary), !PreferSparseDictionary(segment, scan_state, vector_count, sel_count),
        uint64_t(scan_state.layout.dict_count), uint64_t(scan_state.cum_sparse_rows),
        uint64_t(sel_count), uint64_t(vector_count)};
'''
    (build_work / "p06_dict_fsst.cpp").write_text(
        "#include <mutex>\n#include <fstream>\n" + df_txt.replace(marker, marker + p06_hook)
    )
    p02_unit_txt = (P02A_DIR / "unit.cpp").read_text()
    p06_unit = build_work / "p06_unit.cpp"
    p06_unit.write_text(
        p02_unit_txt.replace(
            str(P02A_DIR / "dict_fsst.cpp"),
            str(build_work / "p06_dict_fsst.cpp"),
        )
    )

    # Compile p04_unit.o and p06_unit.o
    row_p04, = [d for d in cc_list if d["file"].endswith("/ub_duckdb_storage_compression_dict_fsst.cpp")]
    row_p06, = [d for d in cc_list if d["file"].endswith("/ub_duckdb_storage_compression.cpp")]
    p04_o = build_work / "p04_unit.o"
    p06_o = build_work / "p06_unit.o"

    for row, src_cpp, dst_o in [(row_p04, p04_unit, p04_o), (row_p06, p06_unit, p06_o)]:
        args = shlex.split(row["command"])
        assert args[0] == "/usr/bin/clang++-12" and args[-4] == "-o" and args[-2] == "-c"
        cmd = args[:-4] + ["-o", str(dst_o), "-c", str(src_cpp)]
        subprocess.run(cmd, check=True, timeout=120)

    # Link duckdb_v5_prof with all three override .o units preceding libduckdb_static.a
    link_line = subprocess.check_output(["ninja", "-t", "commands", "duckdb"], cwd=prof_build_dir, text=True).splitlines()[-1]
    largs = shlex.split(link_line)
    assert largs[:3] == [":", "&&", "/usr/bin/clang++-12"] and largs[-2:] == ["&&", ":"]
    largs = largs[2:-2]
    idx_o = largs.index("-o")
    del largs[idx_o : idx_o + 2]
    for j in range(1, len(largs)):
        if not largs[j].startswith("-"):
            p = (prof_build_dir / largs[j]).resolve()
            assert p.is_file()
            largs[j] = str(p)
    link_cmd = [largs[0], str(p09_prof_o), str(p04_o), str(p06_o), "-o", str(prof_dst)] + largs[1:]
    subprocess.run(link_cmd, check=True, timeout=120)
    prof_dst.chmod(0o755)

    # Positive control gate on (31, 33) paired layout + P09 demand check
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
    spec = json.loads((P05_DIR / "spec.json").read_bytes())
    ref_digests = json.loads((P05_DIR / "equality_upstream.json").read_bytes())["digests"]
    sql_map = spec["sql"]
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

    spec = json.loads((P05_DIR / "spec.json").read_bytes())
    sql_map = spec["sql"]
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
        build_unified_binaries()
    if mode in ("census", "all"):
        run_job_action_and_state_census(64, "0-63")
        run_job_action_and_state_census(8, "0-7")
    if mode in ("timed", "all"):
        run_64c_paired_timing(n_blocks=10, warmups=1, reps=2)
