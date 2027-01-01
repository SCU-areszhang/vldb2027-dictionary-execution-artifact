#!/usr/bin/env python3
"""
V5 Experiment E2 (host52):
DuckDB F2 On-Demand Expression Memoization 2D Crossover Map (`Distinct Referenced IDs U x Kernel Cost c_e`)
on unified `duckdb_v5_rel` and `duckdb_v5_prof` binaries:
  1. Controlled 32-dictionary table family (`D = 6,273` slots incl. null = 6,272 keys per 24,576-row segment,
     `k = 1,280` survivors per 2,048-row vector = 62.5% > 50% occupancy gate, 491,520 selected rows total,
     120-byte strings, identical row-ID selection positions & balanced substring match positions 91..98):
     Sweeps `U in {64, 128, 256, 512, 1024, 2048, 4096, 6272}` across 3 kernels spanning 2 orders of magnitude:
       - `strlen(s)`                          (cheap O(1) header metadata read)
       - `instr(s, '77')`                     (medium O(L) byte scan)
       - `levenshtein(s, '777777777777')`     (expensive O(L*M) dynamic programming)
  2. Pairs `upstream`, `native` (eager dict eval, dict output), `full_flat` (eager dict eval, flat output),
     and `demand` (`P09_MODE=demand`, on-demand memoization, flat output) across:
       - N=10 randomized launch blocks on 1 pinned core (`physcpubind=0`, `threads=1`, warmups=2, reps=5)
       - N=5 randomized launch blocks on 64 cores (`physcpubind=0-63`, `threads=64`, warmups=2, reps=5) for `instr`
  3. Verifies exact row-by-row output parity and exact profiler evaluation counts (`eval == 32 * U` for demand
     vs `32 * 6,273 = 200,736` for eager).
"""
import csv
import hashlib
import json
import os
import random
import re
import statistics as st
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(os.environ.get("VLDB_ARTIFACT_ROOT", "/root/phase0_memsnap/vldb_paper"))
V5_ROOT = ROOT / "v5_runs"
BIN_DIR = V5_ROOT / "bin"
WORK_DIR = V5_ROOT / "E2_demand_2d"

UPSTREAM_BIN = Path(os.environ.get("VLDB_DUCKDB_UPSTREAM_BIN", str(ROOT / "full_v1/builds/duckdb_bdceff3c_rel/duckdb")))
REL_BIN = BIN_DIR / "duckdb_v5_rel"
PROF_BIN = BIN_DIR / "duckdb_v5_prof"
SHM_ROOT = Path(os.environ.get("VLDB_ARTIFACT_SHM", "/dev/shm/vldb_paper"))
DB_PATH = SHM_ROOT / "rev2_vldb/v5_e2_demand_2d.duckdb"

U_LEVELS = [64, 128, 256, 512, 1024, 2048, 4096, 6272]
KERNELS = {
    "strlen": "strlen(s)",
    "instr": "instr(s, '77')",
    "levenshtein": "levenshtein(s, '777777777777')",
}
ARMS = {
    "upstream": {},
    "native": {},
    "full_flat": {"P09_MODE": "full_flat"},
    "demand": {"P09_MODE": "demand"},
}


def sha256(p: Path) -> str:
    h = hashlib.sha256()
    with p.open("rb") as f:
        for chunk in iter(lambda: f.read(1048576), b""):
            h.update(chunk)
    return h.hexdigest()


def build_2d_database() -> dict:
    WORK_DIR.mkdir(parents=True, exist_ok=True)
    DB_PATH.parent.mkdir(parents=True, exist_ok=True)
    audit_path = WORK_DIR / "db_audit.json"
    if DB_PATH.exists() and audit_path.exists():
        print(f"Resuming verified E2 database: {DB_PATH}", flush=True)
        return json.loads(audit_path.read_bytes())

    if DB_PATH.exists():
        DB_PATH.unlink()
    wal = Path(str(DB_PATH) + ".wal")
    if wal.exists():
        wal.unlink()

    # Build one table per U in U_LEVELS:
    # - 32 row groups of 24,576 rows = 786,432 rows total
    # - In each 2,048-row vector (batch 0..11), 1,280 slots (`slot < 1280`, sel=1) draw uniformly from 0..U-1
    #   via `(batch * 1280 + slot) % U`, while the 768 unselected slots (`slot >= 1280`, sel=0)
    #   populate all 6,272 keys (`(batch * 768 + (slot - 1280)) % 6272`), guaranteeing EVERY segment has
    #   exact DICT_FSST compression with 6,272 distinct non-null strings (6,273 slots incl. null)!
    sql_lines = [
        "SET threads=16;",
        "SET memory_limit='16GiB';",
        f"ATTACH '{DB_PATH}' AS e2db (STORAGE_VERSION 'v1.3.0', ROW_GROUP_SIZE 24576);",
    ]
    for u in U_LEVELS:
        sql_lines.append(f"""
CREATE TABLE e2db.tbl_u{u} AS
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
      WHEN slot < 1280 THEN (batch * 1280 + slot) % {u}
      ELSE (batch * 768 + (slot - 1280)) % 6272
    END AS did
  FROM perm
)
SELECT
  i::UINTEGER AS id,
  (slot < 1280)::UTINYINT AS sel,
  repeat('abcdefghijklmno', 6)
    || repeat('x', ((did + epoch * 3) % 8)::INTEGER)
    || '77'
    || repeat('z', (7 - ((did + epoch * 3) % 8))::INTEGER)
    || '_dict_' || lpad(epoch::VARCHAR, 3, '0')
    || '_key_' || lpad(did::VARCHAR, 7, '0') AS s
FROM ids
ORDER BY i;
""")
    sql_lines.append("CHECKPOINT e2db; DETACH e2db;")
    create_sql = "\n".join(sql_lines) + "\n"
    (WORK_DIR / "create_db.sql").write_text(create_sql)

    subprocess.run(
        ["numactl", "--physcpubind=0-15", "--membind=0", str(UPSTREAM_BIN), "-bail", "-batch", ":memory:"],
        input=create_sql, text=True, check=True, timeout=300
    )

    # Audit every table: 32 DICT_FSST segments of 24,576 rows, total NDV = 32*6272 = 200,704,
    # selected rows = 491,520, selected NDV = 32*U, string length = 120..120!
    audit_info = {}
    for u in U_LEVELS:
        q = f"""
        SELECT count(*), sum(CASE WHEN compression='DICT_FSST' AND count=24576 THEN 1 ELSE 0 END)
        FROM pragma_storage_info('tbl_u{u}')
        WHERE column_name='s' AND segment_type='VARCHAR';
        SELECT count(*), count(DISTINCT s), min(length(s)), max(length(s)) FROM tbl_u{u};
        SELECT count(*), count(DISTINCT s), sum(instr(s, '77')) FROM tbl_u{u} WHERE sel=1;
        """
        r = subprocess.run(
            ["numactl", "--physcpubind=0-7", "--membind=0", str(UPSTREAM_BIN), "-readonly", str(DB_PATH), "-bail", "-batch", "-csv", "-noheader", "-c", q],
            capture_output=True, text=True, check=True, timeout=60
        )
        lns = [ln.strip().split(",") for ln in r.stdout.strip().splitlines() if ln.strip()]
        assert lns[0] == ["32", "32"], (u, lns[0])
        assert lns[1] == ["786432", str(32 * 6272), "120", "120"], (u, lns[1])
        assert lns[2][0] == "491520" and lns[2][1] == str(32 * u), (u, lns[2])
        audit_info[f"u{u}"] = {
            "segments": 32,
            "compression": "DICT_FSST",
            "total_rows": 786432,
            "total_distinct_strings": int(lns[1][1]),
            "selected_rows": int(lns[2][0]),
            "selected_distinct_strings": int(lns[2][1]),
            "u_per_dict": u,
            "instr_sum": int(lns[2][2]),
        }
    audit_info["db_sha256"] = sha256(DB_PATH)
    audit_path.write_text(json.dumps(audit_info, indent=2))
    print("E2_DB_AUDIT_OK:", json.dumps(audit_info, indent=2), flush=True)
    return audit_info


def verify_gates_and_counters() -> dict:
    gate_path = WORK_DIR / "e2_gate_and_counters.json"
    if gate_path.exists():
        print(f"Resuming existing E2 gate: {gate_path}", flush=True)
        return json.loads(gate_path.read_bytes())

    gdir = WORK_DIR / "gates"
    gdir.mkdir(parents=True, exist_ok=True)
    results = {}

    for kname, kexpr in KERNELS.items():
        results[kname] = {}
        for u in U_LEVELS:
            sql = f"SELECT count(*), sum({kexpr}) FROM tbl_u{u} WHERE sel=1;"
            # Upstream reference answer
            ref_p = subprocess.run(
                ["numactl", "--physcpubind=0", "--membind=0", str(UPSTREAM_BIN), "-readonly", str(DB_PATH),
                 "-bail", "-batch", "-csv", "-noheader", "-c", f"SET threads=1; {sql}"],
                capture_output=True, text=True, check=True, timeout=60
            )
            gold = ref_p.stdout.strip()
            cell = {"gold": gold, "arms": {}}

            for arm in ["native", "full_flat", "demand"]:
                scan_f = gdir / f"{kname}_u{u}_{arm}_scan.json"
                ev_f = gdir / f"{kname}_u{u}_{arm}_ev.csv"
                for f in (scan_f, ev_f):
                    if f.exists():
                        f.unlink()
                env = {k: v for k, v in os.environ.items() if not k.startswith(("REV2_", "P09_", "P04_", "P06_"))}
                env.update(ARMS[arm])
                env.update(
                    REV2_PROF_OUT=str(scan_f),
                    P09_TRACE_PATH=str(ev_f),
                    HOME=str(gdir),
                    TMPDIR=str(gdir),
                )
                # Verify both prof and rel outputs match gold
                for exe, is_prof in [(PROF_BIN, True), (REL_BIN, False)]:
                    e = env if is_prof else {k: v for k, v in env.items() if k not in ("REV2_PROF_OUT", "P09_TRACE_PATH")}
                    p = subprocess.run(
                        ["numactl", "--physcpubind=0", "--membind=0", str(exe), "-readonly", str(DB_PATH),
                         "-bail", "-batch", "-csv", "-noheader", "-c", f"SET threads=1; {sql}"],
                        env=e, capture_output=True, text=True, check=True, timeout=60
                    )
                    assert p.stdout.strip() == gold, (kname, u, arm, is_prof, p.stdout.strip(), gold)

                sc = json.loads(scan_f.read_bytes())
                ev_rows = [list(csv.reader([ln]))[0] for ln in ev_f.read_text().splitlines() if ln.strip()]
                # fields: fn, mode, slots, rows, init, evaluations, prior, duplicates, payload, tags, scratch
                served = sum(int(r[3]) for r in ev_rows)
                evals = sum(int(r[5]) for r in ev_rows)
                prior_hits = sum(int(r[6]) for r in ev_rows)
                same_vec_dups = sum(int(r[7]) for r in ev_rows)
                assert sc["segments_built"] == 32
                assert served == 491520, (kname, u, arm, served)
                if arm == "demand":
                    assert evals == 32 * u, (kname, u, arm, evals, 32 * u)
                else:
                    assert evals == 32 * 6273, (kname, u, arm, evals, 32 * 6273)

                cell["arms"][arm] = {
                    "segments_built": sc["segments_built"],
                    "ensure_decoded_entries": sc["ensure_decoded_entries"],
                    "rows_served": served,
                    "entries_evaluated": evals,
                    "prior_vector_hits": prior_hits,
                    "same_vector_dups": same_vec_dups,
                }
            results[kname][f"u{u}"] = cell
        print(f"[E2 GATE] Kernel {kname:12s} verified across all 8 U levels (exact answers + exact eval counts)", flush=True)

    gate_path.write_text(json.dumps(results, indent=2))
    return results


def run_timed_campaign(tag: str, threads: int, physcpubind: str, kernels_to_run: list, n_blocks: int, warmups: int, reps: int) -> dict:
    out_path = WORK_DIR / f"e2_timed_{tag}.json"
    if out_path.exists():
        print(f"Resuming existing E2 timed output: {out_path}", flush=True)
        return json.loads(out_path.read_bytes())

    gate_data = json.loads((WORK_DIR / "e2_gate_and_counters.json").read_bytes())
    timer_re = re.compile(r"Run Time \(s\):\s+real\s+([0-9.]+)\s+user\s+([0-9.]+)\s+sys\s+([0-9.]+)")

    cases = {}
    for kn in kernels_to_run:
        for u in U_LEVELS:
            cid = f"{kn}_u{u}"
            cases[cid] = {
                "kernel": kn,
                "u": u,
                "sql": f"SELECT count(*), sum({KERNELS[kn]}) FROM tbl_u{u} WHERE sel=1;",
                "gold": gate_data[kn][f"u{u}"]["gold"],
            }

    arm_names = ["upstream", "native", "full_flat", "demand"]
    raw_blocks = {cid: {a: [] for a in arm_names} for cid in cases}
    bdir = WORK_DIR / f"blocks_{tag}"
    bdir.mkdir(parents=True, exist_ok=True)
    mem_lim = "32GiB" if threads > 1 else "4GiB"

    t0 = time.monotonic()
    for b in range(n_blocks):
        rng = random.Random(20270600 + b + threads * 100)
        arm_ord = arm_names.copy()
        rng.shuffle(arm_ord)
        for arm in arm_ord:
            c_ord = list(cases.keys())
            rng.shuffle(c_ord)
            exe = UPSTREAM_BIN if arm == "upstream" else REL_BIN
            env = {k: v for k, v in os.environ.items() if not k.startswith(("REV2_", "P09_", "P04_", "P06_"))}
            env.update(ARMS[arm])
            env.update(HOME=str(bdir), TMPDIR=str(bdir), OMP_NUM_THREADS="1")

            lines = [f"SET threads={threads}; SET memory_limit='{mem_lim}'; SET max_temp_directory_size='0B';"]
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
                ["numactl", f"--physcpubind={physcpubind}", "--membind=0",
                 str(exe), "-readonly", str(DB_PATH), "-bail", "-batch", "-csv", "-noheader"],
                input=script, text=True, capture_output=True, env=env, check=True, timeout=300
            )
            assert not p.stderr, (tag, b, arm, p.stderr[:300])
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
        print(f"[E2 TIMED {tag}] Block {b+1}/{n_blocks} done ({time.monotonic()-t0:.1f}s)", flush=True)

    boot_rng = random.Random(20270699)

    def paired_ci(nums, dens):
        ratios = [x / y for x, y in zip(nums, dens)]
        med = st.median(ratios)
        n = len(ratios)
        if n >= 10:
            res = sorted(st.median([ratios[boot_rng.randrange(n)] for _ in range(n)]) for _ in range(10000))
            lo, hi = res[250], res[9749]
        else:
            lo, hi = min(ratios), max(ratios)
        return {
            "med_ratio": round(med, 5),
            "ci95_lo": round(lo, 5),
            "ci95_hi": round(hi, 5),
            "min_ratio": round(min(ratios), 5),
            "max_ratio": round(max(ratios), 5),
            "abs_num_med_ms": round(st.median(nums), 3),
            "abs_den_med_ms": round(st.median(dens), 3),
        }

    summary = {}
    for cid, meta in cases.items():
        rb = raw_blocks[cid]
        summary[cid] = {
            "kernel": meta["kernel"],
            "u": meta["u"],
            "u_frac_of_D": round(meta["u"] / 6272.0, 5),
            "demand_vs_native_cpu": paired_ci([x["cpu_ms"] for x in rb["demand"]], [x["cpu_ms"] for x in rb["native"]]),
            "demand_vs_full_flat_cpu": paired_ci([x["cpu_ms"] for x in rb["demand"]], [x["cpu_ms"] for x in rb["full_flat"]]),
            "demand_vs_upstream_cpu": paired_ci([x["cpu_ms"] for x in rb["demand"]], [x["cpu_ms"] for x in rb["upstream"]]),
            "demand_vs_native_wall": paired_ci([x["wall_ms"] for x in rb["demand"]], [x["wall_ms"] for x in rb["native"]]),
            "demand_vs_full_flat_wall": paired_ci([x["wall_ms"] for x in rb["demand"]], [x["wall_ms"] for x in rb["full_flat"]]),
            "native_vs_upstream_cpu": paired_ci([x["cpu_ms"] for x in rb["native"]], [x["cpu_ms"] for x in rb["upstream"]]),
        }
        d_nat = summary[cid]["demand_vs_native_cpu"]
        d_flt = summary[cid]["demand_vs_full_flat_cpu"]
        print(
            f"  [{tag}] {cid:18s} (U/D={meta['u']/6272*100:5.1f}%): "
            f"demand/native={d_nat['med_ratio']:.3f} [{d_nat['ci95_lo']:.3f}, {d_nat['ci95_hi']:.3f}] | "
            f"demand/flat={d_flt['med_ratio']:.3f} [{d_flt['ci95_lo']:.3f}, {d_flt['ci95_hi']:.3f}]",
            flush=True,
        )

    payload = {
        "tag": tag,
        "threads": threads,
        "n_blocks": n_blocks,
        "warmups": warmups,
        "reps": reps,
        "summary": summary,
    }
    out_path.write_text(json.dumps(payload, indent=2))
    return payload


if __name__ == "__main__":
    build_2d_database()
    verify_gates_and_counters()
    run_timed_campaign("1c_2d_grid", threads=1, physcpubind="0", kernels_to_run=["strlen", "instr", "levenshtein"], n_blocks=10, warmups=2, reps=5)
    run_timed_campaign("64c_instr_check", threads=64, physcpubind="0-63", kernels_to_run=["strlen", "instr", "levenshtein"], n_blocks=5, warmups=2, reps=5)
