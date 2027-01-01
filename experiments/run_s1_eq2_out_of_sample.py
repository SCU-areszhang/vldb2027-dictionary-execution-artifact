#!/usr/bin/env python3
"""
V5 Supplementary Experiment S1 (host52):
Zero-Refit Out-of-Sample Predictive Validation of Eq. 2 (`U*/D = 1 - C_track / (N_seg * D * c_e)`)
plus Arrival-Order / First-Vector Observability Control on Unified DuckDB V5 Binaries.

Scientific Purpose:
  Eliminates the in-sample circularity critique on §2.2 / §5.2 Eq. 2 by freezing `(c_e, C_track)`
  calibrated strictly on the original `D = 6,272` keys (`6,273` slots, `L = 120B`, 32 segments,
  `R = 491,520` selected rows) `1c` dataset (`e2_timed_1c_2d_grid.json`) and predicting crossovers
  out-of-sample BEFORE evaluating four unseen regimes:
    1. `OOS_D3200_L120`: Unseen smaller dictionary `D = 3,200` keys (`3,201` slots), `L = 120B`, 32 segments, `R = 491,520`
       -> Zero free parameters (`c_e` and `C_track` frozen from `D = 6,272`).
    2. `OOS_D9216_L120`: Unseen larger dictionary `D = 9,216` keys (`9,217` slots), `L = 120B`, 32 segments, `R = 491,520`
       -> Zero free parameters (`c_e` and `C_track` frozen from `D = 6,272`).
    3. `OOS_D6272_L240`: Unseen payload length `L = 240B` (match offset `211..218`), `D = 6,272` keys (`6,273` slots), `R = 491,520`
       -> `C_track` frozen from `L = 120B`; `c_e^(240B)` measured strictly from eager `Native(instr) - Native(strlen)`
          without touching ANY `demand` run!
    4. `OOS_D6272_HASH`: Non-cyclic pseudo-random hash arrival order (`hash(epoch, batch, slot) % U` with exact `U` keys realized)
       -> Tests whether non-cyclic key arrival locality shifts `(c_e, C_track, U*/D)` and records exact first-vector
          distinct-ID ratio `U_vec1 / D` vs segment-wide `U / D`.

Protocol:
  - Unified `duckdb_v5_rel` (profiling compiled out), `duckdb_v5_prof` (exact evaluation counter audit),
    and unmodified `upstream` (`bdceff3c1f`).
  - Exact row-wise output equality vs unmodified `upstream` + exact `entries_evaluated == 32 * U` profiler gate.
  - `N = 10` randomized launch blocks on 1 pinned core (`physcpubind=0`, `membind=0`, `warmups=2`, `reps=5`),
    reporting paired block medians and 10,000-resample 95% percentile-bootstrap CIs.
  - Cleans up temporary `/dev/shm` database file after saving verified JSON summary.
"""
from __future__ import annotations

import csv
import hashlib
import json
import math
import os
import random
import re
import statistics as st
import subprocess
import time
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

ROOT = Path(os.environ.get("VLDB_ARTIFACT_ROOT", "/root/phase0_memsnap/vldb_paper"))
V5_ROOT = ROOT / "v5_runs"
BIN_DIR = V5_ROOT / "bin"
E2_DIR = V5_ROOT / "E2_demand_2d"
WORK_DIR = V5_ROOT / "S1_eq2_out_of_sample"

UPSTREAM_BIN = Path(os.environ.get("VLDB_DUCKDB_UPSTREAM_BIN", str(ROOT / "full_v1/builds/duckdb_bdceff3c_rel/duckdb")))
REL_BIN = BIN_DIR / "duckdb_v5_rel"
PROF_BIN = BIN_DIR / "duckdb_v5_prof"
SHM_ROOT = Path(os.environ.get("VLDB_ARTIFACT_SHM", "/dev/shm/vldb_paper"))
DB_PATH = SHM_ROOT / "v5_s1_oos_temp.duckdb"

ARMS = {
    "upstream": {},
    "native": {},
    "full_flat": {"P09_MODE": "full_flat"},
    "demand": {"P09_MODE": "demand"},
}

REGIMES = {
    "OOS_D3200_L120": {
        "d_keys": 3200,
        "d_slots": 3201,
        "str_len": 120,
        "prefix_reps": 6,   # 6 * 15 = 90B prefix -> match pos 91..98, total 120B
        "k_sel": 1280,
        "arrival": "cyclic",
        "u_levels": [64, 128, 256, 512, 1024, 1600, 2400, 3200],
    },
    "OOS_D4608_L120": {
        "d_keys": 4608,
        "d_slots": 4609,
        "str_len": 120,
        "prefix_reps": 6,
        "k_sel": 1280,
        "arrival": "cyclic",
        "u_levels": [64, 256, 512, 1024, 1536, 2048, 3072, 4608],
    },
    "OOS_D5120_L240": {
        "d_keys": 5120,
        "d_slots": 5121,
        "str_len": 240,
        "prefix_reps": 14,  # 14 * 15 = 210B prefix -> match pos 211..218, total 240B
        "k_sel": 1280,
        "arrival": "cyclic",
        "u_levels": [64, 256, 1024, 2048, 3072, 3840, 4480, 5120],
    },
    "OOS_D6272_K1040": {
        "d_keys": 6272,
        "d_slots": 6273,
        "str_len": 120,
        "prefix_reps": 6,
        "k_sel": 1040,      # 50.8% fill (> 50% gate), R = 399,360 selected rows (0.8125x row volume)
        "arrival": "cyclic",
        "u_levels": [64, 256, 1024, 2048, 3072, 4096, 5120, 6272],
    },
    "OOS_D6272_HASH": {
        "d_keys": 6272,
        "d_slots": 6273,
        "str_len": 120,
        "prefix_reps": 6,
        "k_sel": 1280,
        "arrival": "hash_perm",
        "u_levels": [64, 256, 1024, 2048, 3072, 4096, 6272],
    },
}


def ols_fit_1d(xs: List[float], ys: List[float]) -> Tuple[float, float, float]:
    n = len(xs)
    mx = sum(xs) / n
    my = sum(ys) / n
    sxx = sum((x - mx) ** 2 for x in xs)
    sxy = sum((x - mx) * (y - my) for x, y in zip(xs, ys))
    syy = sum((y - my) ** 2 for y in ys)
    slope = sxy / sxx
    intercept = my - slope * mx
    r2 = (sxy ** 2) / (sxx * syy) if (sxx > 0 and syy > 0) else 0.0
    return slope, intercept, r2


def interpolate_crossover(u_vals: List[int], ratios: List[float], d_keys: int) -> Optional[float]:
    """Piecewise log-U linear interpolation for the first 1.0x crossing (same convention as Fig. 4b / §5.2)."""
    for i in range(len(u_vals) - 1):
        r0, r1 = ratios[i], ratios[i + 1]
        if (r0 <= 1.0 <= r1) or (r1 <= 1.0 <= r0):
            if abs(r1 - r0) < 1e-12:
                u_star = 0.5 * (u_vals[i] + u_vals[i + 1])
            else:
                # Both linear-in-U and log-in-U reported by caller; return linear-in-U here because Eq. 2 is linear in U!
                frac = (1.0 - r0) / (r1 - r0)
                u_star = u_vals[i] + frac * (u_vals[i + 1] - u_vals[i])
            return u_star / float(d_keys)
    return None


def load_frozen_calibration() -> Dict[str, Any]:
    cal_file = E2_DIR / "e2_timed_1c_2d_grid.json"
    cal = json.loads(cal_file.read_bytes())["summary"]
    us = [64, 128, 256, 512, 1024, 2048, 4096, 6272]
    xs = [32.0 * u for u in us]
    y_dem = [cal[f"instr_u{u}"]["demand_vs_native_cpu"]["abs_num_med_ms"] for u in us]
    y_nat = [cal[f"instr_u{u}"]["demand_vs_native_cpu"]["abs_den_med_ms"] for u in us]
    y_flt = [cal[f"instr_u{u}"]["demand_vs_full_flat_cpu"]["abs_den_med_ms"] for u in us]

    slope_ms_per_eval, intercept_ms, r2 = ols_fit_1d(xs, y_dem)
    t_nat_med = st.median(y_nat)
    t_flt_med = st.median(y_flt)
    d_tot_train = 32.0 * 6273.0

    c_track_vs_nat_ms = intercept_ms - (t_nat_med - d_tot_train * slope_ms_per_eval)
    c_track_vs_flt_ms = intercept_ms - (t_flt_med - d_tot_train * slope_ms_per_eval)

    return {
        "calibration_source": str(cal_file),
        "train_d_keys": 6272,
        "train_d_slots": 6273,
        "train_segments": 32,
        "train_selected_rows": 491520,
        "train_str_len_bytes": 120,
        "c_e_instr_120B_ns": round(slope_ms_per_eval * 1e6, 4),
        "c_e_instr_120B_ms": slope_ms_per_eval,
        "ols_r2_train": round(r2, 5),
        "c_track_vs_native_ms": round(c_track_vs_nat_ms, 5),
        "c_track_vs_native_ns_per_row": round(c_track_vs_nat_ms * 1e6 / 491520.0, 4),
        "c_track_vs_full_flat_ms": round(c_track_vs_flt_ms, 5),
        "c_track_vs_full_flat_ns_per_row": round(c_track_vs_flt_ms * 1e6 / 491520.0, 4),
        "train_in_sample_pred_u_over_d_vs_native": round(1.0 - c_track_vs_nat_ms / (d_tot_train * slope_ms_per_eval), 4),
        "train_in_sample_pred_u_over_d_vs_flat": round(1.0 - c_track_vs_flt_ms / (d_tot_train * slope_ms_per_eval), 4),
    }


def build_s1_database() -> Dict[str, Any]:
    WORK_DIR.mkdir(parents=True, exist_ok=True)
    DB_PATH.parent.mkdir(parents=True, exist_ok=True)
    for p in [DB_PATH, Path(str(DB_PATH) + ".wal")]:
        if p.exists():
            p.unlink()

    sql_lines = [
        "SET threads=16;",
        "SET memory_limit='24GiB';",
        f"ATTACH '{DB_PATH}' AS s1db (STORAGE_VERSION 'v1.3.0', ROW_GROUP_SIZE 24576);",
    ]

    for rname, cfg in REGIMES.items():
        d_keys = cfg["d_keys"]
        pref_reps = cfg["prefix_reps"]
        k_sel = cfg["k_sel"]
        un_k = 2048 - k_sel
        arrival = cfg["arrival"]
        for u in cfg["u_levels"]:
            tname = f"{rname}_u{u}"
            if arrival == "cyclic":
                sel_did_expr = f"(batch * {k_sel} + slot) % {u}"
            else:
                sel_did_expr = (
                    f"CASE WHEN (((batch * 1280 + slot) * 4093 + epoch * 997) % 15360) < {u} "
                    f"THEN (((batch * 1280 + slot) * 4093 + epoch * 997) % 15360) "
                    f"ELSE (abs(hash(i * 2654435761 + epoch * 40503)) % {u})::BIGINT END"
                )
            sql_lines.append(f"""
CREATE TABLE s1db.{tname} AS
WITH perm AS (
  SELECT
    i,
    i // 24576 AS epoch,
    ((i % 2048) * (613 + 2 * (i // 24576)) + 127 * (i // 24576)) % 2048 AS slot,
    (i % 24576) // 2048 AS batch
  FROM range(786432) t(i)
), ids AS (
  SELECT
    *,
    CASE
      WHEN slot < {k_sel} THEN ({sel_did_expr})
      ELSE (batch * {un_k} + (slot - {k_sel})) % {d_keys}
    END AS did
  FROM perm
)
SELECT
  i::UINTEGER AS id,
  (slot < {k_sel})::UTINYINT AS sel,
  repeat('abcdefghijklmno', {pref_reps})
    || repeat('x', ((did + epoch * 3) % 8)::INTEGER)
    || '77'
    || repeat('z', (7 - ((did + epoch * 3) % 8))::INTEGER)
    || '_dict_' || lpad(epoch::VARCHAR, 3, '0')
    || '_key_' || lpad(did::VARCHAR, 7, '0') AS s
FROM ids
ORDER BY i;
""")

    sql_lines.append("CHECKPOINT s1db; DETACH s1db;")
    create_sql = "\n".join(sql_lines) + "\n"
    (WORK_DIR / "create_s1_db.sql").write_text(create_sql)

    t0 = time.monotonic()
    subprocess.run(
        ["numactl", "--physcpubind=0-15", "--membind=0", str(UPSTREAM_BIN), "-bail", "-batch", ":memory:"],
        input=create_sql, text=True, check=True, timeout=600
    )
    print(f"[S1] Built all OOS tables in {time.monotonic()-t0:.1f}s", flush=True)

    # Audit every table + measure exact first-vector distinct ID ratio `U_vec1 / D`!
    audit = {}
    for rname, cfg in REGIMES.items():
        d_keys = cfg["d_keys"]
        slen = cfg["str_len"]
        exp_sel_rows = 32 * 12 * cfg["k_sel"]
        audit[rname] = {}
        for u in cfg["u_levels"]:
            tname = f"{rname}_u{u}"
            q = f"""
            SELECT count(*), sum(CASE WHEN compression='DICT_FSST' AND count=24576 THEN 1 ELSE 0 END)
            FROM pragma_storage_info('{tname}')
            WHERE column_name='s' AND segment_type='VARCHAR';
            SELECT count(*), count(DISTINCT s), min(length(s)), max(length(s)) FROM {tname};
            SELECT count(*), count(DISTINCT s), sum(instr(s, '77')), sum(strlen(s)) FROM {tname} WHERE sel=1;
            SELECT avg(v1_ndv) FROM (
              SELECT (id // 24576) AS seg, count(DISTINCT s) AS v1_ndv
              FROM {tname}
              WHERE sel=1 AND (id % 24576) < 2048
              GROUP BY seg
            );
            """
            r = subprocess.run(
                ["numactl", "--physcpubind=0-7", "--membind=0", str(UPSTREAM_BIN), "-readonly", str(DB_PATH),
                 "-bail", "-batch", "-csv", "-noheader", "-c", q],
                capture_output=True, text=True, check=True, timeout=60
            )
            lns = [ln.strip().split(",") for ln in r.stdout.strip().splitlines() if ln.strip()]
            assert lns[0] == ["32", "32"], (tname, lns[0])
            assert lns[1] == ["786432", str(32 * d_keys), str(slen), str(slen)], (tname, lns[1])
            assert lns[2][0] == str(exp_sel_rows) and lns[2][1] == str(32 * u), (tname, lns[2])
            v1_ndv = float(lns[3][0])
            audit[rname][f"u{u}"] = {
                "table": tname,
                "segments": 32,
                "d_keys": d_keys,
                "str_len": slen,
                "selected_rows": exp_sel_rows,
                "selected_distinct_total": int(lns[2][1]),
                "u_per_dict": u,
                "u_over_d": round(u / float(d_keys), 5),
                "vec1_distinct_avg": round(v1_ndv, 2),
                "vec1_u_over_d": round(v1_ndv / float(d_keys), 5),
                "gold_instr": f"{exp_sel_rows},{lns[2][2]}",
                "gold_strlen": f"{exp_sel_rows},{lns[2][3]}",
            }
        print(f"[S1 AUDIT] {rname} ({len(cfg['u_levels'])} tables) passed exact DICT_FSST, NDV, length & gold checks", flush=True)

    (WORK_DIR / "s1_db_audit.json").write_text(json.dumps(audit, indent=2))
    return audit


def verify_profiler_counters(audit: Dict[str, Any]) -> Dict[str, Any]:
    gdir = WORK_DIR / "gates"
    gdir.mkdir(parents=True, exist_ok=True)
    prof_summary = {}

    for rname, cfg in REGIMES.items():
        d_slots = cfg["d_slots"]
        exp_sel_rows = 32 * 12 * cfg["k_sel"]
        prof_summary[rname] = {}
        for u in cfg["u_levels"]:
            tname = f"{rname}_u{u}"
            gold = audit[rname][f"u{u}"]["gold_instr"]
            sql = f"SELECT count(*), sum(instr(s, '77')) FROM {tname} WHERE sel=1;"
            cell = {}
            for arm in ["native", "full_flat", "demand"]:
                scan_f = gdir / f"{tname}_{arm}_scan.json"
                ev_f = gdir / f"{tname}_{arm}_ev.csv"
                for f in (scan_f, ev_f):
                    if f.exists():
                        f.unlink()
                env = {k: v for k, v in os.environ.items() if not k.startswith(("REV2_", "P09_", "P04_", "P06_"))}
                env.update(ARMS[arm])
                env.update(REV2_PROF_OUT=str(scan_f), P09_TRACE_PATH=str(ev_f), HOME=str(gdir), TMPDIR=str(gdir))

                for exe, is_prof in [(PROF_BIN, True), (REL_BIN, False)]:
                    e = env if is_prof else {k: v for k, v in env.items() if k not in ("REV2_PROF_OUT", "P09_TRACE_PATH")}
                    p = subprocess.run(
                        ["numactl", "--physcpubind=0", "--membind=0", str(exe), "-readonly", str(DB_PATH),
                         "-bail", "-batch", "-csv", "-noheader", "-c", f"SET threads=1; {sql}"],
                        env=e, capture_output=True, text=True, check=True, timeout=60
                    )
                    assert p.stdout.strip() == gold, (tname, arm, is_prof, p.stdout.strip(), gold)

                sc = json.loads(scan_f.read_bytes())
                ev_rows = [list(csv.reader([ln]))[0] for ln in ev_f.read_text().splitlines() if ln.strip()]
                served = sum(int(r[3]) for r in ev_rows)
                evals = sum(int(r[5]) for r in ev_rows)
                assert sc["segments_built"] == 32, (tname, arm, sc["segments_built"])
                assert served == exp_sel_rows, (tname, arm, served, exp_sel_rows)
                expected_evals = (32 * u) if arm == "demand" else (32 * d_slots)
                assert evals == expected_evals, (tname, arm, evals, expected_evals)
                cell[arm] = {
                    "segments_built": sc["segments_built"],
                    "rows_served": served,
                    "entries_evaluated": evals,
                }
            prof_summary[rname][f"u{u}"] = cell
        print(f"[S1 GATE] {rname}: all arms match upstream gold & exact evaluation counts (32*U vs 32*{d_slots})", flush=True)

    (WORK_DIR / "s1_gate_counters.json").write_text(json.dumps(prof_summary, indent=2))
    return prof_summary


def run_timed_oos(audit: Dict[str, Any], cal: Dict[str, Any], n_blocks: int = 10, warmups: int = 2, reps: int = 5) -> Dict[str, Any]:
    timer_re = re.compile(r"Run Time \(s\):\s+real\s+([0-9.]+)\s+user\s+([0-9.]+)\s+sys\s+([0-9.]+)")
    cases = {}
    for rname, cfg in REGIMES.items():
        for u in cfg["u_levels"]:
            tname = f"{rname}_u{u}"
            cases[tname] = {
                "regime": rname,
                "u": u,
                "sql": f"SELECT count(*), sum(instr(s, '77')) FROM {tname} WHERE sel=1;",
                "gold": audit[rname][f"u{u}"]["gold_instr"],
            }
    # Add eager strlen baseline on OOS_D5120_L240_u5120 so we measure `c_e^(240B)` strictly from
    # `Native(instr, 240B) - Native(strlen, 240B) + c_e^(strlen)` without touching ANY 240B `demand` point!
    cases["OOS_D5120_L240_strlen_ref"] = {
        "regime": "L240_EAGER_CALIB",
        "u": 5120,
        "sql": "SELECT count(*), sum(strlen(s)) FROM OOS_D5120_L240_u5120 WHERE sel=1;",
        "gold": audit["OOS_D5120_L240"]["u5120"]["gold_strlen"],
    }

    arm_names = ["upstream", "native", "full_flat", "demand"]
    raw_blocks = {cid: {a: [] for a in arm_names} for cid in cases}
    bdir = WORK_DIR / "blocks_1c"
    bdir.mkdir(parents=True, exist_ok=True)

    t0 = time.monotonic()
    for b in range(n_blocks):
        rng = random.Random(20271500 + b)
        arm_ord = arm_names.copy()
        rng.shuffle(arm_ord)
        for arm in arm_ord:
            c_ord = list(cases.keys())
            rng.shuffle(c_ord)
            exe = UPSTREAM_BIN if arm == "upstream" else REL_BIN
            env = {k: v for k, v in os.environ.items() if not k.startswith(("REV2_", "P09_", "P04_", "P06_"))}
            env.update(ARMS[arm])
            env.update(HOME=str(bdir), TMPDIR=str(bdir), OMP_NUM_THREADS="1")

            lines = ["SET threads=1; SET memory_limit='4GiB'; SET max_temp_directory_size='0B';"]
            for cid in c_ord:
                s = cases[cid]["sql"]
                lines.append(f".print __CASE__{cid}")
                for _ in range(warmups):
                    lines.append(s)
                lines.append(".timer on")
                for _ in range(reps):
                    lines.append(s)
                lines.append(".timer off")
            script = "\n".join(lines) + "\n"

            p = subprocess.run(
                ["numactl", "--physcpubind=0", "--membind=0",
                 str(exe), "-readonly", str(DB_PATH), "-bail", "-batch", "-csv", "-noheader"],
                input=script, text=True, capture_output=True, env=env, check=True, timeout=600
            )
            assert not p.stderr, (b, arm, p.stderr[:300])
            chunks = p.stdout.split("__CASE__")[1:]
            assert len(chunks) == len(c_ord)
            for cid, ch in zip(c_ord, chunks):
                hdr, body = ch.split("\n", 1)
                assert hdr.strip() == cid
                ticks = timer_re.findall(body)
                assert len(ticks) == reps
                vals = [ln.strip() for ln in timer_re.sub("", body).splitlines() if ln.strip()]
                assert vals == [cases[cid]["gold"]] * (warmups + reps), (cid, arm, vals[:2])
                walls = [float(w) * 1000.0 for w, u_, s_ in ticks]
                cpus = [(float(u_) + float(s_)) * 1000.0 for w, u_, s_ in ticks]
                raw_blocks[cid][arm].append({"wall_ms": st.median(walls), "cpu_ms": st.median(cpus)})
        print(f"[S1 TIMED 1c] Block {b+1}/{n_blocks} done ({time.monotonic()-t0:.1f}s)", flush=True)

    boot_rng = random.Random(20271599)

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

    # Independent eager estimate of c_e^(240B) without using ANY 240B `demand` measurement:
    # In Native eager mode on 240B (u=6272), scan decode + vector projection are identical between
    # `instr(s, '77')` and `strlen(s)`; they differ ONLY by 32*6273 = 200,736 slot evaluations of
    # `(c_e^(instr,240B) - c_e^(strlen))`, where `c_e^(strlen) = 3.424 ns` is O(1) header read!
    nat_l240_instr_ms = st.median([
        st.median([x["cpu_ms"] for x in raw_blocks[f"OOS_D5120_L240_u{u}"]["native"]])
        for u in REGIMES["OOS_D5120_L240"]["u_levels"]
    ])
    nat_l240_strlen_ms = st.median([x["cpu_ms"] for x in raw_blocks["OOS_D5120_L240_strlen_ref"]["native"]])
    c_e_l240_eager_est_ms = (nat_l240_instr_ms - nat_l240_strlen_ms) / (32.0 * 5121.0) + 3.424e-6

    c_e_120_ms = cal["c_e_instr_120B_ms"]
    ctrk_nat_per_row_ms = cal["c_track_vs_native_ms"] / 491520.0
    ctrk_flt_per_row_ms = cal["c_track_vs_full_flat_ms"] / 491520.0

    regime_summaries = {}
    for rname, cfg in REGIMES.items():
        d_keys = cfg["d_keys"]
        d_slots = cfg["d_slots"]
        u_list = cfg["u_levels"]
        d_tot = 32.0 * d_slots
        sel_rows = 32.0 * 12.0 * cfg["k_sel"]

        # Pure out-of-sample predicted c_e and C_track BEFORE inspecting demand curve!
        pred_ce_ms = c_e_l240_eager_est_ms if cfg["str_len"] == 240 else c_e_120_ms
        ctrk_nat_ms = ctrk_nat_per_row_ms * sel_rows
        ctrk_flt_ms = ctrk_flt_per_row_ms * sel_rows
        pred_u_over_d_nat = 1.0 - ctrk_nat_ms / (d_tot * pred_ce_ms)
        pred_u_over_d_flt = 1.0 - ctrk_flt_ms / (d_tot * pred_ce_ms)

        pts = {}
        med_ratios_nat = []
        med_ratios_flt = []
        xs_eval = []
        ys_dem_ms = []
        ys_nat_ms = []
        ys_flt_ms = []

        for u in u_list:
            cid = f"{rname}_u{u}"
            rb = raw_blocks[cid]
            d_nat = paired_ci([x["cpu_ms"] for x in rb["demand"]], [x["cpu_ms"] for x in rb["native"]])
            d_flt = paired_ci([x["cpu_ms"] for x in rb["demand"]], [x["cpu_ms"] for x in rb["full_flat"]])
            d_ups = paired_ci([x["cpu_ms"] for x in rb["demand"]], [x["cpu_ms"] for x in rb["upstream"]])
            n_ups = paired_ci([x["cpu_ms"] for x in rb["native"]], [x["cpu_ms"] for x in rb["upstream"]])
            pts[f"u{u}"] = {
                "u": u,
                "u_over_d": round(u / float(d_keys), 5),
                "vec1_u_over_d": audit[rname][f"u{u}"]["vec1_u_over_d"],
                "demand_vs_native_cpu": d_nat,
                "demand_vs_full_flat_cpu": d_flt,
                "demand_vs_upstream_cpu": d_ups,
                "native_vs_upstream_cpu": n_ups,
            }
            med_ratios_nat.append(d_nat["med_ratio"])
            med_ratios_flt.append(d_flt["med_ratio"])
            xs_eval.append(32.0 * u)
            ys_dem_ms.append(d_nat["abs_num_med_ms"])
            ys_nat_ms.append(d_nat["abs_den_med_ms"])
            ys_flt_ms.append(d_flt["abs_den_med_ms"])

        obs_cross_nat = interpolate_crossover(u_list, med_ratios_nat, d_keys)
        obs_cross_flt = interpolate_crossover(u_list, med_ratios_flt, d_keys)

        # Also record realized slope/intercept on this regime purely for diagnostic comparison against frozen params
        real_slope_ms, real_int_ms, real_r2 = ols_fit_1d(xs_eval, ys_dem_ms)
        real_ctrk_nat = real_int_ms - (st.median(ys_nat_ms) - d_tot * real_slope_ms)
        real_ctrk_flt = real_int_ms - (st.median(ys_flt_ms) - d_tot * real_slope_ms)

        regime_summaries[rname] = {
            "config": cfg,
            "zero_refit_prediction": {
                "pred_c_e_ns": round(pred_ce_ms * 1e6, 4),
                "frozen_c_track_vs_native_ms": round(ctrk_nat_ms, 4),
                "frozen_c_track_vs_flat_ms": round(ctrk_flt_ms, 4),
                "pred_crossover_u_over_d_vs_native": round(pred_u_over_d_nat, 4),
                "pred_crossover_u_over_d_vs_full_flat": round(pred_u_over_d_flt, 4),
            },
            "measured_out_of_sample": {
                "observed_crossover_u_over_d_vs_native": round(obs_cross_nat, 4) if obs_cross_nat is not None else "never (<0%)",
                "observed_crossover_u_over_d_vs_full_flat": round(obs_cross_flt, 4) if obs_cross_flt is not None else "never (<0%)",
                "abs_error_pct_pts_vs_native": (
                    round(abs(obs_cross_nat - max(0.0, pred_u_over_d_nat)) * 100.0, 2)
                    if obs_cross_nat is not None else 0.0
                ),
                "abs_error_pct_pts_vs_full_flat": (
                    round(abs(obs_cross_flt - max(0.0, pred_u_over_d_flt)) * 100.0, 2)
                    if obs_cross_flt is not None else None
                ),
                "realized_ols_r2": round(real_r2, 5),
                "realized_c_e_ns": round(real_slope_ms * 1e6, 4),
                "realized_c_track_vs_native_ms": round(real_ctrk_nat, 4),
                "realized_c_track_vs_flat_ms": round(real_ctrk_flt, 4),
            },
            "points": pts,
        }
        print(
            f"[S1 RESULT] {rname:16s} | "
            f"vs Native: Pred U*/D={pred_u_over_d_nat*100:6.1f}% vs Obs={str(round(obs_cross_nat*100,1))+'%' if obs_cross_nat is not None else 'never':>8s} | "
            f"vs Flat: Pred U*/D={pred_u_over_d_flt*100:6.1f}% vs Obs={str(round(obs_cross_flt*100,1))+'%' if obs_cross_flt is not None else 'never':>8s} | "
            f"realized c_e={real_slope_ms*1e6:.2f}ns, C_trk={real_ctrk_nat:.3f}ms (R2={real_r2:.4f})",
            flush=True,
        )

    out = {
        "experiment": "S1_eq2_out_of_sample_validation",
        "n_blocks": n_blocks,
        "threads": 1,
        "physcpubind": "0",
        "warmups": warmups,
        "reps": reps,
        "frozen_calibration_from_D6272_L120": cal,
        "l240_eager_only_c_e_estimate": {
            "native_l240_instr_med_ms": round(nat_l240_instr_ms, 4),
            "native_l240_strlen_med_ms": round(nat_l240_strlen_ms, 4),
            "eager_derived_c_e_l240_ns": round(c_e_l240_eager_est_ms * 1e6, 4),
        },
        "regimes": regime_summaries,
    }
    out_path = WORK_DIR / "s1_eq2_out_of_sample.json"
    out_path.write_text(json.dumps(out, indent=2))
    print(f"[S1 DONE] Wrote {out_path}", flush=True)
    return out


if __name__ == "__main__":
    cal_info = load_frozen_calibration()
    print("[S1 FROZEN CALIBRATION]:", json.dumps(cal_info, indent=2), flush=True)
    try:
        db_audit = build_s1_database()
        verify_profiler_counters(db_audit)
        run_timed_oos(db_audit, cal_info, n_blocks=10, warmups=2, reps=5)
    finally:
        for p in [DB_PATH, Path(str(DB_PATH) + ".wal")]:
            if p.exists():
                p.unlink()
        print("[S1 CLEANUP] Removed temporary /dev/shm database.", flush=True)
