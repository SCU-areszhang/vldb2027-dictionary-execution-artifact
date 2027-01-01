#!/usr/bin/env python3
"""
V5 Supplementary Experiment S3 (host52):
Hardware-Counter (`perf stat`) & Topology Attribution of DuckDB `GroupBy` `8c` vs. `64c` Strategy Reversal.

Scientific Purpose:
  In §4.2, §5.1, and §8.2, `GroupBy` over `e05_clean` (`67.1M` rows, `2,654` sparse-eligible segments,
  `D ~ 6,966` entries) exhibits a striking placement reversal between built dictionaries (`Native` at `k >= 33`)
  and flat sparse vectors (`Always Sparse`):
    - At `8c` (single CCD sharing one 32 MiB L3 cache), `GroupBy` PROFITS from the built dictionary (`0.88x` CPU).
    - At `64c` (full socket across 8 CCDs / 8 x 32 MiB L3 slices), `GroupBy` LOSES with the built dictionary (`1.64x` CPU),
      even though `Substr` (non-aggregating control) consistently prefers `Always Sparse` at low `k` across all core counts.

  To isolate WHY this reversal occurs (shared-CCD L3 residency vs. cross-CCD coherence / DRAM bandwidth vs. 64-thread
  parallelism), we hold storage, query, and binaries fixed (`duckdb_v5_rel`, `duckdb_v5_prof`, `upstream`) and evaluate
  FOUR controlled socket-0 topologies:
    1. `1c_pinned`       (`physcpubind=0`, `threads=1`)
    2. `8c_same_ccd`     (`8c_l3_0`: 8 cores inside CCD 0 sharing ONE 32 MiB L3)
    3. `8c_spread_8ccd`  (`8c_spread_1sock`: 8 cores placed 1-per-CCD across ALL 8 CCDs of socket 0 — SAME 8 threads,
                          isolating cross-CCD L3 traffic from 64-thread contention!)
    4. `64c_1sock`       (all 64 physical cores across the 8 CCDs of socket 0)

  Measurements:
    A. Exact result parity against unmodified `upstream` + `duckdb_v5_prof` scan counters (`segments_built`,
       `ns_ensure_total`, `ensure_decoded_entries`, `sparse_decoded_entries`, `dict_vector_emits`).
    B. `N = 10` randomized timing blocks (`upstream`, `native`, `always_sparse`) across `GroupBy` and `Substr`
       at `k in {33, 512, 1025}` (`warmups=1`, `reps=3`), reporting paired medians and 95% bootstrap CIs.
    C. `N = 5` interleaved startup-subtracted AMD Zen 4 `perf stat` sessions (`n_exec = 8` minus `SELECT 1;` startup)
       on `k = 33` (`GroupBy` and `Substr`) across `8c_same_ccd`, `8c_spread_8ccd`, and `64c_1sock`, using two
       unmultiplexed 5-counter hardware PMU groups:
         - Group A: `cycles`, `instructions`, `ls_dmnd_fills_from_sys.int_cache` (same-CCD L3 fills),
                    `ls_dmnd_fills_from_sys.ext_cache_local` (cross-CCD L3 fills on socket 0),
                    `ls_dmnd_fills_from_sys.mem_io_local` (local DRAM fills)
         - Group B: `cache-references`, `cache-misses`, `l2_cache_misses_from_dc_misses`,
                    `l1_dtlb_misses`, `l2_dtlb_misses`
"""
from __future__ import annotations

import json
import os
import random
import re
import statistics as st
import subprocess
import time
from pathlib import Path
from typing import Any, Dict, List, Tuple

ROOT = Path(os.environ.get("VLDB_ARTIFACT_ROOT", "/root/phase0_memsnap/vldb_paper"))
V5_ROOT = ROOT / "v5_runs"
BIN_DIR = V5_ROOT / "bin"
WORK_DIR = V5_ROOT / "S3_groupby_topology_perf"

UPSTREAM_BIN = Path(os.environ.get("VLDB_DUCKDB_UPSTREAM_BIN", str(ROOT / "full_v1/builds/duckdb_bdceff3c_rel/duckdb")))
REL_BIN = BIN_DIR / "duckdb_v5_rel"
PROF_BIN = BIN_DIR / "duckdb_v5_prof"
SHM_ROOT = Path(os.environ.get("VLDB_ARTIFACT_SHM", "/dev/shm/vldb_paper"))
CLEAN_DB = Path(os.environ.get("VLDB_CLEAN_SWEEP_DB", str(SHM_ROOT / "rev2_vldb/e05_clean_sweep.duckdb")))

ARMS = {
    "upstream": {},
    "native": {"REV2_POLICY": "native", "REV2_FEW_ROWS_CUTOFF": "32"},
    "always_sparse": {"REV2_POLICY": "always_sparse", "REV2_FEW_ROWS_CUTOFF": "32"},
}

PMU_GROUP_A = [
    "cycles",
    "instructions",
    "ls_dmnd_fills_from_sys.int_cache",
    "ls_dmnd_fills_from_sys.ext_cache_local",
    "ls_dmnd_fills_from_sys.mem_io_local",
]
PMU_GROUP_B = [
    "cache-references",
    "cache-misses",
    "l2_cache_misses_from_dc_misses",
    "l1_dtlb_misses",
    "l2_dtlb_misses",
]


def discover_socket0_topologies() -> Dict[str, Dict[str, Any]]:
    """Use Linux sysfs L3 cache shared_cpu_list on socket 0 so CCD bindings are hardware-exact."""
    # Map socket-0 physical cores (first brother of each thread_siblings_list on node 0) grouped by L3 index3 id
    node0_cpus = set()
    n0_list = Path("/sys/devices/system/node/node0/cpulist").read_text().strip()
    for part in n0_list.split(","):
        if "-" in part:
            a, b = map(int, part.split("-"))
            node0_cpus.update(range(a, b + 1))
        else:
            node0_cpus.add(int(part))

    phys_on_node0 = []
    seen_sib = set()
    for c in sorted(node0_cpus):
        sib = Path(f"/sys/devices/system/cpu/cpu{c}/topology/thread_siblings_list").read_text().strip()
        first = int(re.split(r"[,-]", sib)[0])
        if first not in seen_sib and first in node0_cpus:
            seen_sib.add(first)
            phys_on_node0.append(first)

    ccd_map: Dict[str, List[int]] = {}
    for c in phys_on_node0:
        l3_shared = Path(f"/sys/devices/system/cpu/cpu{c}/cache/index3/shared_cpu_list").read_text().strip()
        ccd_map.setdefault(l3_shared, []).append(c)

    ccds = [sorted(v) for _, v in sorted(ccd_map.items(), key=lambda kv: min(kv[1]))]
    assert len(ccds) >= 8 and len(ccds[0]) >= 8, ccds
    ccd0_8 = ",".join(map(str, ccds[0][:8]))
    spread_8 = ",".join(str(ccd[0]) for ccd in ccds[:8])
    all_64 = ",".join(map(str, sorted(phys_on_node0)[:64]))
    core0 = str(ccds[0][0])

    return {
        "1c_pinned": {"threads": 1, "physcpubind": core0, "desc": "1 physical core on socket 0 CCD 0"},
        "8c_same_ccd": {"threads": 8, "physcpubind": ccd0_8, "desc": "8 physical cores sharing 1x32 MiB L3 on CCD 0"},
        "8c_spread_8ccd": {"threads": 8, "physcpubind": spread_8, "desc": "8 physical cores (1 per CCD) across 8x32 MiB L3s on socket 0"},
        "64c_1sock": {"threads": 64, "physcpubind": all_64, "desc": "All 64 physical cores across 8 CCDs on socket 0"},
    }


def make_queries() -> Dict[str, str]:
    qs = {}
    for k in [33, 512, 1025]:
        qs[f"GroupBy_k{k}"] = f"SELECT count(*), sum(c) FROM (SELECT s, count(*) AS c FROM e05_clean WHERE vec_rank < {k} GROUP BY s);"
        qs[f"Substr_k{k}"] = f"SELECT count(*), sum(ascii(substr(s, 40, 1)) + ascii(substr(s, 110, 1))) FROM e05_clean WHERE vec_rank < {k};"
    return qs


def verify_and_profile(topos: Dict[str, Dict[str, Any]], queries: Dict[str, str]) -> Tuple[Dict[str, str], Dict[str, Any]]:
    gdir = WORK_DIR / "gates"
    gdir.mkdir(parents=True, exist_ok=True)
    golds: Dict[str, str] = {}
    prof_out: Dict[str, Any] = {}

    for qid, sql in queries.items():
        p = subprocess.run(
            ["numactl", f"--physcpubind={topos['8c_same_ccd']['physcpubind']}", "--membind=0",
             str(UPSTREAM_BIN), "-readonly", str(CLEAN_DB), "-bail", "-batch", "-csv", "-noheader",
             "-c", f"SET threads=8; {sql}"],
            capture_output=True, text=True, check=True, timeout=60
        )
        golds[qid] = p.stdout.strip()

    for tname, tcfg in topos.items():
        prof_out[tname] = {}
        nth = tcfg["threads"]
        bind = tcfg["physcpubind"]
        for qid, sql in queries.items():
            prof_out[tname][qid] = {}
            for arm in ("native", "always_sparse"):
                pf = gdir / f"prof_{tname}_{qid}_{arm}.json"
                if pf.exists():
                    pf.unlink()
                env = {k: v for k, v in os.environ.items() if not k.startswith(("REV2_", "P09_", "P04_", "P06_"))}
                env.update(ARMS[arm])
                env.update(REV2_PROF_OUT=str(pf), HOME=str(gdir), TMPDIR=str(gdir))
                r = subprocess.run(
                    ["numactl", f"--physcpubind={bind}", "--membind=0",
                     str(PROF_BIN), "-readonly", str(CLEAN_DB), "-bail", "-batch", "-csv", "-noheader",
                     "-c", f"SET threads={nth}; {sql}"],
                    env=env, capture_output=True, text=True, check=True, timeout=120
                )
                assert r.stdout.strip() == golds[qid], (tname, qid, arm, r.stdout.strip(), golds[qid])
                pr = json.loads(pf.read_bytes())
                prof_out[tname][qid][arm] = {
                    "segments_built": pr.get("segments_built", 0),
                    "ensure_decoded_entries": pr.get("ensure_decoded_entries", 0),
                    "sparse_decoded_entries": pr.get("sparse_decoded_entries", 0),
                    "dict_vector_emits": pr.get("dict_vector_emits", 0),
                    "sparse_copy_vectors": pr.get("sparse_copy_vectors", 0),
                    "ns_ensure_total_ms": round(pr.get("ns_ensure_total", 0) / 1e6, 3),
                    "expr_dict_opt_builds": pr.get("expr_dict_opt_builds", 0),
                    "expr_dict_opt_cache_hits": pr.get("expr_dict_opt_cache_hits", 0),
                }
        print(f"[S3 GATE] Topology {tname:16s} verified across {len(queries)} queries x 2 arms", flush=True)

    return golds, prof_out


def run_timed_topologies(topos: Dict[str, Dict[str, Any]], queries: Dict[str, str], golds: Dict[str, str], n_blocks: int = 10) -> Dict[str, Any]:
    timer_re = re.compile(r"Run Time \(s\):\s+real\s+([0-9.]+)\s+user\s+([0-9.]+)\s+sys\s+([0-9.]+)")
    bdir = WORK_DIR / "timed_blocks"
    bdir.mkdir(parents=True, exist_ok=True)
    arm_names = ["upstream", "native", "always_sparse"]
    boot_rng = random.Random(20273199)

    def paired_ci(nums: List[float], dens: List[float]) -> Dict[str, Any]:
        ratios = [x / y for x, y in zip(nums, dens)]
        med = st.median(ratios)
        n = len(ratios)
        res = sorted(st.median([ratios[boot_rng.randrange(n)] for _ in range(n)]) for _ in range(10000))
        return {
            "med_ratio": round(med, 5),
            "ci95_lo": round(res[250], 5),
            "ci95_hi": round(res[9749], 5),
            "abs_num_med_ms": round(st.median(nums), 3),
            "abs_den_med_ms": round(st.median(dens), 3),
            "block_ratios": [round(r, 5) for r in ratios],
        }

    timed_summary: Dict[str, Any] = {}
    t0 = time.monotonic()

    for tname, tcfg in topos.items():
        nth = tcfg["threads"]
        bind = tcfg["physcpubind"]
        warmups = 1
        reps = 3 if nth >= 8 else 2
        mem_lim = "64GiB" if nth >= 64 else "16GiB"
        # At 1c, 67.1M rows takes ~1.2s/query, so restrict 1c to k=33 (GroupBy_k33 & Substr_k33) to keep runtime crisp!
        q_keys = ["GroupBy_k33", "Substr_k33"] if nth == 1 else list(queries.keys())
        raw = {qid: {a: [] for a in arm_names} for qid in q_keys}

        for b in range(n_blocks):
            rng = random.Random(20273100 + b + nth * 37 + len(tname))
            a_ord = arm_names.copy()
            rng.shuffle(a_ord)
            for arm in a_ord:
                q_ord = q_keys.copy()
                rng.shuffle(q_ord)
                exe = UPSTREAM_BIN if arm == "upstream" else REL_BIN
                env = {k: v for k, v in os.environ.items() if not k.startswith(("REV2_", "P09_", "P04_", "P06_"))}
                env.update(ARMS[arm])
                env.update(HOME=str(bdir), TMPDIR=str(bdir), OMP_NUM_THREADS="1")

                lines = [f"SET threads={nth}; SET memory_limit='{mem_lim}'; SET max_temp_directory_size='0B';"]
                for qid in q_ord:
                    s = queries[qid]
                    lines.append(f".print __Q__{qid}")
                    for _ in range(warmups):
                        lines.append(s)
                    lines.append(".timer on")
                    for _ in range(reps):
                        lines.append(s)
                    lines.append(".timer off")
                script = "\n".join(lines) + "\n"

                p = subprocess.run(
                    ["numactl", f"--physcpubind={bind}", "--membind=0",
                     str(exe), "-readonly", str(CLEAN_DB), "-bail", "-batch", "-csv", "-noheader"],
                    input=script, text=True, capture_output=True, env=env, check=True, timeout=600
                )
                assert not p.stderr, (tname, b, arm, p.stderr[:300])
                chunks = p.stdout.split("__Q__")[1:]
                assert len(chunks) == len(q_ord)
                for qid, ch in zip(q_ord, chunks):
                    hdr, body = ch.split("\n", 1)
                    assert hdr.strip() == qid
                    ticks = timer_re.findall(body)
                    assert len(ticks) == reps
                    vals = [ln.strip() for ln in timer_re.sub("", body).splitlines() if ln.strip()]
                    assert vals == [golds[qid]] * (warmups + reps), (tname, qid, arm, vals[:2])
                    walls = [float(w) * 1000.0 for w, u_, s_ in ticks]
                    cpus = [(float(u_) + float(s_)) * 1000.0 for w, u_, s_ in ticks]
                    raw[qid][arm].append({"wall_ms": st.median(walls), "cpu_ms": st.median(cpus)})

        timed_summary[tname] = {}
        for qid in q_keys:
            rq = raw[qid]
            timed_summary[tname][qid] = {
                "built_vs_sparse_cpu": paired_ci([x["cpu_ms"] for x in rq["native"]], [x["cpu_ms"] for x in rq["always_sparse"]]),
                "built_vs_sparse_wall": paired_ci([x["wall_ms"] for x in rq["native"]], [x["wall_ms"] for x in rq["always_sparse"]]),
                "sparse_vs_upstream_cpu": paired_ci([x["cpu_ms"] for x in rq["always_sparse"]], [x["cpu_ms"] for x in rq["upstream"]]),
                "native_vs_upstream_cpu": paired_ci([x["cpu_ms"] for x in rq["native"]], [x["cpu_ms"] for x in rq["upstream"]]),
            }
            bc = timed_summary[tname][qid]["built_vs_sparse_cpu"]
            bw = timed_summary[tname][qid]["built_vs_sparse_wall"]
            print(
                f"  [S3 TIMED {tname:16s}] {qid:13s}: Built/Sparse CPU={bc['med_ratio']:.3f}x [{bc['ci95_lo']:.3f},{bc['ci95_hi']:.3f}] "
                f"({bc['abs_num_med_ms']:.1f} vs {bc['abs_den_med_ms']:.1f} ms) | Wall={bw['med_ratio']:.3f}x ({bw['abs_num_med_ms']:.1f} vs {bw['abs_den_med_ms']:.1f} ms)",
                flush=True,
            )
        print(f"[S3 TIMED] {tname} N={n_blocks} blocks done ({time.monotonic()-t0:.1f}s)", flush=True)

    return timed_summary


def run_perf_group(bind: str, nth: int, arm: str, sql: str, events: List[str], n_warm: int, n_exec: int, pdir: Path) -> Dict[str, float]:
    mem_lim = "64GiB" if nth >= 64 else "16GiB"

    def _measure(warm_cnt: int, exec_cnt: int) -> Dict[str, float]:
        lines = [f"SET threads={nth}; SET memory_limit='{mem_lim}'; SET max_temp_directory_size='0B';", ".mode trash"]
        for _ in range(warm_cnt + exec_cnt):
            lines.append(sql)
        stdin_txt = "\n".join(lines) + "\n"
        pout = pdir / f"perf_{os.getpid()}_{time.time_ns()}.csv"
        env = {k: v for k, v in os.environ.items() if not k.startswith(("REV2_", "P09_", "P04_", "P06_"))}
        env.update(ARMS[arm])
        env.update(HOME=str(pdir), TMPDIR=str(pdir), OMP_NUM_THREADS="1")
        cmd = [
            "perf", "stat", "-x,", "-o", str(pout), "-e", ",".join(events),
            "numactl", f"--physcpubind={bind}", "--membind=0",
            str(REL_BIN), "-readonly", "-batch", "-bail", str(CLEAN_DB)
        ]
        subprocess.run(cmd, input=stdin_txt, env=env, capture_output=True, text=True, check=True, timeout=300)
        vals: Dict[str, float] = {}
        for ln in pout.read_text().splitlines():
            parts = ln.split(",")
            if len(parts) >= 3 and parts[0] and parts[0][0].isdigit():
                ev_name = parts[2].split(":")[0].strip()
                vals[ev_name] = float(parts[0])
        pout.unlink(missing_ok=True)
        return vals

    # Subtract a warmups-only session (`n_warm` executions) from a (`n_warm + n_exec`) session!
    # That subtracts BOTH process startup/DB open AND warmup cache-priming identically!
    v_full = _measure(n_warm, n_exec)
    v_base = _measure(n_warm, 0)
    return {ev: (v_full[ev] - v_base[ev]) / float(n_exec) for ev in events}


def run_pmu_attribution(topos: Dict[str, Dict[str, Any]], queries: Dict[str, str], n_reps: int = 5) -> Dict[str, Any]:
    pdir = WORK_DIR / "perf_tmp"
    pdir.mkdir(parents=True, exist_ok=True)
    target_topos = ["8c_same_ccd", "8c_spread_8ccd", "64c_1sock"]
    target_qs = ["GroupBy_k33", "Substr_k33"]
    all_events = PMU_GROUP_A + PMU_GROUP_B

    raw_pmu: Dict[str, Any] = {
        tn: {q: {a: {ev: [] for ev in all_events} for a in ("native", "always_sparse")} for q in target_qs}
        for tn in target_topos
    }

    t0 = time.monotonic()
    for rep in range(n_reps):
        rng = random.Random(20273500 + rep)
        combos = [(tn, q, a) for tn in target_topos for q in target_qs for a in ("native", "always_sparse")]
        rng.shuffle(combos)
        for tn, q, a in combos:
            bind = topos[tn]["physcpubind"]
            nth = topos[tn]["threads"]
            va = run_perf_group(bind, nth, a, queries[q], PMU_GROUP_A, n_warm=2, n_exec=8, pdir=pdir)
            vb = run_perf_group(bind, nth, a, queries[q], PMU_GROUP_B, n_warm=2, n_exec=8, pdir=pdir)
            for ev, val in {**va, **vb}.items():
                raw_pmu[tn][q][a][ev].append(val)
        print(f"[S3 PMU] Interleaved block {rep+1}/{n_reps} done ({time.monotonic()-t0:.1f}s)", flush=True)

    pmu_summary: Dict[str, Any] = {}
    for tn in target_topos:
        pmu_summary[tn] = {}
        for q in target_qs:
            pmu_summary[tn][q] = {}
            for a in ("native", "always_sparse"):
                meds = {ev: round(st.median(raw_pmu[tn][q][a][ev]), 1) for ev in all_events}
                meds["ipc"] = round(meds["instructions"] / max(1.0, meds["cycles"]), 4)
                meds["cache_miss_pct"] = round(100.0 * meds["cache-misses"] / max(1.0, meds["cache-references"]), 2)
                tot_sys_fills = max(
                    1.0,
                    meds["ls_dmnd_fills_from_sys.int_cache"]
                    + meds["ls_dmnd_fills_from_sys.ext_cache_local"]
                    + meds["ls_dmnd_fills_from_sys.mem_io_local"],
                )
                meds["share_same_ccd_l3_pct"] = round(100.0 * meds["ls_dmnd_fills_from_sys.int_cache"] / tot_sys_fills, 2)
                meds["share_cross_ccd_l3_pct"] = round(100.0 * meds["ls_dmnd_fills_from_sys.ext_cache_local"] / tot_sys_fills, 2)
                meds["share_dram_pct"] = round(100.0 * meds["ls_dmnd_fills_from_sys.mem_io_local"] / tot_sys_fills, 2)
                pmu_summary[tn][q][a] = meds

            bn = pmu_summary[tn][q]["native"]
            bs = pmu_summary[tn][q]["always_sparse"]
            pmu_summary[tn][q]["built_over_sparse_ratios"] = {
                ev: round(bn[ev] / max(1.0, bs[ev]), 4) for ev in all_events
            }
            r = pmu_summary[tn][q]["built_over_sparse_ratios"]
            print(
                f"  [S3 PMU {tn:16s} {q:11s}] Built/Sparse: cycles={r['cycles']:.3f}x instr={r['instructions']:.3f}x "
                f"(IPC {bn['ipc']:.2f} vs {bs['ipc']:.2f}) | sameCCD_L3={r['ls_dmnd_fills_from_sys.int_cache']:.2f}x "
                f"crossCCD_L3={bn['ls_dmnd_fills_from_sys.ext_cache_local']/1e6:.2f}M vs {bs['ls_dmnd_fills_from_sys.ext_cache_local']/1e6:.2f}M "
                f"DRAM={bn['ls_dmnd_fills_from_sys.mem_io_local']/1e6:.2f}M vs {bs['ls_dmnd_fills_from_sys.mem_io_local']/1e6:.2f}M",
                flush=True,
            )

    return pmu_summary


if __name__ == "__main__":
    WORK_DIR.mkdir(parents=True, exist_ok=True)
    topos = discover_socket0_topologies()
    print("[S3 TOPOLOGIES]:", json.dumps(topos, indent=2), flush=True)
    qs = make_queries()
    golds, prof_info = verify_and_profile(topos, qs)
    timed_info = run_timed_topologies(topos, qs, golds, n_blocks=10)
    pmu_info = run_pmu_attribution(topos, qs, n_reps=5)

    payload = {
        "experiment": "S3_groupby_topology_reversal_pmu_attribution",
        "database": str(CLEAN_DB),
        "topologies": topos,
        "profiler_counters": prof_info,
        "timed_10blocks": timed_info,
        "zen4_pmu_5blocks_warmup_subtracted": pmu_info,
    }
    out_file = WORK_DIR / "s3_groupby_topology_perf.json"
    out_file.write_text(json.dumps(payload, indent=2))
    print(f"[S3 DONE] Wrote {out_file}", flush=True)
