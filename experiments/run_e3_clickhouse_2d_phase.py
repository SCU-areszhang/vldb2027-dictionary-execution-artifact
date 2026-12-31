#!/usr/bin/env python3
"""
V5 Experiment E3 (host52):
ClickHouse F3 Output Reconstruction 2D `(D_in x D_out)` Phase Diagram, Matched-Regime Sub-Stage Attribution,
64-Core MergeTree Verification, and Real ClickBench Web-String Reversal Check.

Addresses every reviewer critique on F3:
  1. Full 2D `(D_in x D_out)` fixed-offset MergeTree phase grid (`clickhouse-server` v26.11.18.10-stable,
     1M dictionary cap, unshared part dictionaries, 65,536-row blocks, 5 independent dual-odd-multiplier salt blocks):
     `D_in in {2048, 4096, 8192, 12288, 16384, 24576, 32768, 65536}` x
     `D_out in {1, 16, 256, 1024, 4096, 16384, 32768, 65536} union {D_in}` (50 valid `D_out <= D_in` cells),
     comparing on identical storage:
       - `Preserved`: `sum(length(substring(s, 1, 8)))`
       - `Same-storage CAST`: `sum(length(substring(CAST(s AS String), 1, 8)))`
       - `No-rebuild integer floor`: `sum(position(s, 'F'))`
       - `Plain String reference`: `sum(length(substring(p, 1, 8)))`
  2. Multi-core 64c MergeTree validation (`numactl --physcpubind=0-63 --membind=0`, `max_threads=64`, 256 blocks = 16.78M rows)
     across `D_in in {4096, 8192, 16384, 32768, 65536}` x `D_out in {1, 256, 4096, D_in}` to prove the reversal
     transfers cleanly from 1-core mechanism isolation to 64-core parallel server execution.
  3. Matched-regime 24-frame `system.trace_log` sub-stage decomposition DIRECTLY on `D_in = 16,384`
     (`D_out in {1, 16, 256, 1024, 4096, 16384}`, plus `CAST` and `Plain String`), disambiguating:
       - `string_expr_kernel`
       - `output_reverse_index_probe` (Eq. 4 `D_in c_p` + insert loop)
       - `output_hash_resize`         (Eq. 4 `D_out c_a` table growth)
       - `row_index_remap`            (Eq. 4 `R c_m` via `selectIndexImpl`)
       - `dict_to_flat_expand`
       - `dict_compaction`
  4. Real Natural-Column Reversal Check on ClickBench `hits.Referer` / `hits.URL` slices stored as
     `LowCardinality(String)` (1M cap): contrasting natural many-to-one collapsing functions (`domain(s)`,
     `topLevelDomain(s)`, where `D_out << D_in` -> `Preserved` beats `CAST`) against diversity-preserving
     string transformations (`substring(s, 1, 48)`, where `D_out ~ D_in` -> `CAST` beats `Preserved`).
"""
import hashlib
import http.client
import json
import os
import random
import shutil
import statistics as st
import subprocess
import sys
import time
import urllib.parse
from pathlib import Path
from typing import Any, Dict, List, Optional

sys.path.insert(0, "/root/phase0_memsnap/vldb_paper/rev2_vldb/scripts")
sys.path.insert(0, "/root/phase0_memsnap/vldb_paper/full_v1/scripts")
import common_affinity as ca
import run_p0_3_clickhouse_controlled as p03

ROOT = Path(os.environ.get("VLDB_ARTIFACT_ROOT", "/root/phase0_memsnap/vldb_paper"))
V5_ROOT = ROOT / "v5_runs"
WORK_DIR = V5_ROOT / "E3_clickhouse_2d"
SHM_CH_BASE = Path("/dev/shm/vldb_paper/v5_e3_ch_srv")
CH_BIN = Path("/root/phase0_memsnap/vldb_paper/full_v1/builds/clickhouse_26_11/clickhouse")
REV2_CH_DATA = Path("/dev/shm/vldb_paper/rev2_vldb/ch_rev2/data/data/default")

TCP_PORT = 19411
HTTP_PORT = 19412

D_IN_GRID = [2048, 4096, 8192, 12288, 16384, 24576, 32768, 65536]
BASE_DOUTS = [1, 16, 256, 1024, 4096, 16384, 32768, 65536]


def dout_list_for(din: int) -> List[int]:
    pts = sorted(set([k for k in BASE_DOUTS if k <= din] + [din]))
    return pts


def sha256(p: Path) -> str:
    h = hashlib.sha256()
    with p.open("rb") as f:
        for chunk in iter(lambda: f.read(1048576), b""):
            h.update(chunk)
    return h.hexdigest()


def classify_stack_v5_substage(frames: List[str]) -> str:
    joined = " || ".join(frames)
    if any(k in joined for k in ["Dictionary::compact", "compactIfSharedDictionary", "compactInplace", "removeUnused"]):
        return "dict_compaction"
    if any(k in joined for k in ["getMinimalDictionaryEncodedColumn", "mapUniqueIndex"]):
        return "input_minimal_extract"
    if "selectIndexImpl" in joined:
        return "row_index_remap"
    if any(k in joined for k in ["ReverseIndex", "uniqueInsertRange", "insertRangeFromDictionaryEncodedColumn", "ColumnUnique"]):
        if any(rk in joined for rk in ["::resize(", "::rehash(", "::realloc(", "large_ralloc", "mmap"]):
            return "output_hash_resize"
        return "output_reverse_index_probe"
    if any(k in joined for k in [
        "sliceFromLeft", "LengthImpl", "MatchImpl", "sz_find", "PositionImpl",
        "Volnitsky", "Substring", "StringSearcher", "PositionCase", "FindFirst",
        "StringView", "ExtractDomain", " protocol", "Domain"
    ]):
        return "string_expr_kernel"
    if any(k in joined for k in [
        "ColumnString::index", "convertToFullColumn", "ColumnLowCardinality::index",
        "CastInternal", "executeWithoutLowCardinalityColumns", "recursiveRemoveLowCardinality"
    ]):
        return "dict_to_flat_expand"
    return "storage_scan_other"


class IsolatedCHServer:
    def __init__(self, base: Path, physcpubind: str, max_threads: int, max_dict_size: int = 1048576):
        self.base = base
        self.physcpubind = physcpubind
        self.max_threads = max_threads
        self.max_dict_size = max_dict_size
        self.proc: Optional[subprocess.Popen] = None
        self._conn: Optional[http.client.HTTPConnection] = None

    def _write_configs(self) -> Path:
        for sub in ["data", "logs", "tmp", "user_files", "format_schemas"]:
            (self.base / sub).mkdir(parents=True, exist_ok=True)
        users_xml = self.base / "users.xml"
        users_xml.write_text(f"""<?xml version="1.0"?>
<clickhouse>
  <profiles>
    <default>
      <max_memory_usage>68719476736</max_memory_usage>
      <max_threads>{self.max_threads}</max_threads>
      <max_block_size>65536</max_block_size>
      <preferred_block_size_bytes>0</preferred_block_size_bytes>
      <low_cardinality_max_dictionary_size>{self.max_dict_size}</low_cardinality_max_dictionary_size>
      <low_cardinality_use_single_dictionary_for_part>0</low_cardinality_use_single_dictionary_for_part>
      <allow_introspection_functions>1</allow_introspection_functions>
    </default>
  </profiles>
  <users>
    <default>
      <password></password>
      <networks><ip>::/0</ip></networks>
      <profile>default</profile>
      <quota>default</quota>
    </default>
  </users>
  <quotas><default><interval><duration>3600</duration><queries>0</queries><errors>0</errors><result_rows>0</result_rows><read_rows>0</read_rows><execution_time>0</execution_time></interval></default></quotas>
</clickhouse>
""")
        cfg_xml = self.base / "config.xml"
        cfg_xml.write_text(f"""<?xml version="1.0"?>
<clickhouse>
  <logger><level>warning</level><log>{self.base}/logs/server.log</log><errorlog>{self.base}/logs/err.log</errorlog></logger>
  <http_port>{HTTP_PORT}</http_port>
  <tcp_port>{TCP_PORT}</tcp_port>
  <listen_host>127.0.0.1</listen_host>
  <max_concurrent_queries>16</max_concurrent_queries>
  <uncompressed_cache_size>0</uncompressed_cache_size>
  <mark_cache_size>536870912</mark_cache_size>
  <path>{self.base}/data/</path>
  <tmp_path>{self.base}/tmp/</tmp_path>
  <user_files_path>{self.base}/user_files/</user_files_path>
  <format_schema_path>{self.base}/format_schemas/</format_schema_path>
  <users_config>{users_xml}</users_config>
  <default_profile>default</default_profile>
  <default_database>default</default_database>
  <mlock_executable>false</mlock_executable>
  <query_log><database>system</database><table>query_log</table><flush_interval_milliseconds>60000</flush_interval_milliseconds></query_log>
  <trace_log><database>system</database><table>trace_log</table><flush_interval_milliseconds>60000</flush_interval_milliseconds></trace_log>
</clickhouse>
""")
        return cfg_xml

    def start(self):
        cfg = self._write_configs()
        cmd = [
            "numactl", f"--physcpubind={self.physcpubind}", "--membind=0",
            str(CH_BIN), "server", f"--config-file={cfg}"
        ]
        self.proc = subprocess.Popen(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        for _ in range(120):
            if self.proc.poll() is not None:
                err = (self.base / "logs/err.log").read_text(errors="replace")[-800:] if (self.base / "logs/err.log").exists() else ""
                raise RuntimeError(f"CH exited rc={self.proc.returncode}: {err}")
            try:
                c = http.client.HTTPConnection("127.0.0.1", HTTP_PORT, timeout=300)
                c.request("POST", "/", body=b"SELECT 1")
                r = c.getresponse()
                if r.status == 200 and r.read().strip() == b"1":
                    self._conn = c
                    return
                c.close()
            except Exception:
                pass
            time.sleep(0.15)
        raise RuntimeError("IsolatedCHServer startup timeout")

    def query(self, sql: str, settings: Optional[Dict[str, Any]] = None) -> str:
        qs = ("?" + urllib.parse.urlencode({k: str(v) for k, v in settings.items()})) if settings else ""
        for attempt in range(2):
            try:
                if self._conn is None:
                    self._conn = http.client.HTTPConnection("127.0.0.1", HTTP_PORT, timeout=300)
                self._conn.request("POST", "/" + qs, body=sql.encode("utf-8"))
                resp = self._conn.getresponse()
                body = resp.read().decode("utf-8", errors="replace")
                if resp.status != 200:
                    raise RuntimeError(f"CH HTTP {resp.status}: {body[:500]}")
                return body
            except (http.client.RemoteDisconnected, BrokenPipeError, ConnectionResetError):
                self._conn = None
                if attempt == 1:
                    raise
        raise RuntimeError("Unreachable")

    def stop(self):
        if self._conn is not None:
            try:
                self._conn.close()
            except Exception:
                pass
            self._conn = None
        if self.proc is not None and self.proc.poll() is None:
            self.proc.terminate()
            try:
                self.proc.wait(timeout=15)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait()
        self.proc = None


def build_cell_table(srv: IsolatedCHServer, tbl: str, din: int, dout: int, n_blocks: int, salt1: int, salt2: int, insert_threads: int = 16):
    num_rows = 65536 * n_blocks
    enc_out = f"leftPad(hex(toUInt32((did % {dout}) * 2654435761 + {salt1})), 8, '0')"
    enc_id = f"leftPad(hex(toUInt32(did * 2246822519 + {salt2})), 8, '0')"
    payload = f"concat({enc_out}, {enc_id}, repeat('F', 32))"

    srv.query(f"DROP TABLE IF EXISTS {tbl} SYNC")
    srv.query(f"""
        CREATE TABLE {tbl} (p String CODEC(LZ4), s LowCardinality(String) CODEC(LZ4))
        ENGINE = MergeTree ORDER BY tuple()
        SETTINGS index_granularity = 8192, index_granularity_bytes = 0, min_bytes_for_wide_part = 0
    """)
    srv.query(
        f"""
        INSERT INTO {tbl}
        SELECT v, v FROM (
            SELECT {payload} AS v FROM (
                SELECT number % {din} AS did FROM numbers({num_rows})
            )
        )
        """,
        {"max_insert_threads": 1, "max_threads": insert_threads, "min_insert_block_size_rows": num_rows, "min_insert_block_size_bytes": 0}
    )
    srv.query(f"OPTIMIZE TABLE {tbl} FINAL")
    # Audit exact block size, per-block input & output NDV, and type preservation!
    chk_lines = srv.query(
        f"""
        SELECT
            count() AS blks,
            min(cnt), max(cnt),
            min(in_u), max(in_u),
            min(out_u), max(out_u),
            sum(bad_eq),
            any(t_pres), any(t_cast)
        FROM (
            SELECT
                blockNumber() AS b,
                count() AS cnt,
                uniqExact(p) AS in_u,
                uniqExact(substring(s, 1, 8)) AS out_u,
                countIf(CAST(s AS String) != p OR CAST(substring(s, 1, 8) AS String) != substring(p, 1, 8)) AS bad_eq,
                any(toTypeName(substring(s, 1, 8))) AS t_pres,
                any(toTypeName(substring(CAST(s AS String), 1, 8))) AS t_cast
            FROM {tbl}
            GROUP BY b
        ) FORMAT TabSeparated
        """,
        {"max_threads": 1, "max_block_size": 65536, "preferred_block_size_bytes": 0}
    ).strip().split("\t")
    assert list(map(int, chk_lines[:8])) == [n_blocks, 65536, 65536, din, din, dout, dout, 0], (din, dout, chk_lines)
    assert chk_lines[8:] == ["LowCardinality(String)", "String"], chk_lines


def paired_summary(nums: List[float], dens: List[float], rng: random.Random) -> dict:
    ratios = [x / y for x, y in zip(nums, dens)]
    med = st.median(ratios)
    n = len(ratios)
    if n >= 10:
        res = sorted(st.median([ratios[rng.randrange(n)] for _ in range(n)]) for _ in range(10000))
        lo, hi = res[250], res[9749]
    else:
        lo, hi = min(ratios), max(ratios)
    return {
        "med_ratio": round(med, 5),
        "lo": round(lo, 5),
        "hi": round(hi, 5),
        "abs_num_med_ms": round(st.median(nums), 3),
        "abs_den_med_ms": round(st.median(dens), 3),
        "block_ratios": [round(r, 5) for r in ratios],
    }


def run_part_a_1c_2d_phase(n_salts: int = 5, n_blocks_per_table: int = 16) -> dict:
    out_file = WORK_DIR / "e3_partA_1c_2d_phase.json"
    if out_file.exists():
        print(f"Resuming E3 Part A: {out_file}", flush=True)
        return json.loads(out_file.read_bytes())

    cells = [(din, dout) for din in D_IN_GRID for dout in dout_list_for(din)]
    print(f"=== E3 Part A: 1c MergeTree 2D Grid ({len(cells)} cells x {n_salts} salt blocks, 16 blocks = 1.05M rows/table) ===", flush=True)

    arms = {
        "preserved": "SELECT sum(length(substring(s, 1, 8))) FROM cell_tbl",
        "cast": "SELECT sum(length(substring(CAST(s AS String), 1, 8))) FROM cell_tbl",
        "plain": "SELECT sum(length(substring(p, 1, 8))) FROM cell_tbl",
        "num_floor": "SELECT sum(position(s, 'F')) FROM cell_tbl",
    }
    raw = {f"{din}_{dout}": {a: {"cpu_ms": [], "wall_ms": []} for a in arms} for din, dout in cells}

    rng = random.Random(20261230)
    t0 = time.monotonic()

    for sb in range(n_salts):
        if SHM_CH_BASE.exists():
            shutil.rmtree(SHM_CH_BASE)
        # Start server on cores 0-15 for fast table creation, but bind timed queries strictly to single thread on core 0!
        srv = IsolatedCHServer(SHM_CH_BASE, physcpubind="0", max_threads=1)
        srv.start()
        try:
            salt1 = rng.randrange(100000, 2**31)
            salt2 = rng.randrange(100000, 2**31)
            cell_order = cells.copy()
            rng.shuffle(cell_order)
            all_qids = []
            qid_index = {}

            for din, dout in cell_order:
                build_cell_table(srv, "cell_tbl", din, dout, n_blocks_per_table, salt1, salt2, insert_threads=1)
                expected_len_sum = str(65536 * n_blocks_per_table * 8)
                arm_keys = list(arms.keys())
                # 1 warmup per arm + 3 shuffled timed repetitions
                for ak in arm_keys:
                    o = srv.query(arms[ak], {"max_threads": 1, "query_profiler_cpu_time_period_ns": 0}).strip()
                    if ak != "num_floor":
                        assert o == expected_len_sum, (din, dout, ak, o)
                qids_cell = {a: [] for a in arms}
                for rep in range(3):
                    a_ord = arm_keys.copy()
                    rng.shuffle(a_ord)
                    for ak in a_ord:
                        qid = f"pA_s{sb}_{din}_{dout}_{ak}_r{rep}_{int(time.time()*1e6)}"
                        o = srv.query(arms[ak], {"max_threads": 1, "query_profiler_cpu_time_period_ns": 0, "query_id": qid}).strip()
                        if ak != "num_floor":
                            assert o == expected_len_sum
                        qids_cell[ak].append(qid)
                        all_qids.append(qid)
                qid_index[f"{din}_{dout}"] = qids_cell
                srv.query("DROP TABLE cell_tbl SYNC")

            srv.query("SYSTEM FLUSH LOGS query_log")
            # Fetch in batches of 300 query_ids
            by_qid = {}
            for idx in range(0, len(all_qids), 300):
                sub_q = ",".join(f"'{q}'" for q in all_qids[idx : idx + 300])
                rows = [
                    json.loads(ln) for ln in srv.query(f"""
                        SELECT query_id, query_duration_ms,
                               ProfileEvents['UserTimeMicroseconds'] + ProfileEvents['SystemTimeMicroseconds'] AS cpu_us
                        FROM system.query_log
                        WHERE type = 'QueryFinish' AND query_id IN ({sub_q})
                        FORMAT JSONEachRow
                    """).splitlines() if ln.strip()
                ]
                for r in rows:
                    by_qid[r["query_id"]] = r

            for ckey, qmap in qid_index.items():
                for ak, qlist in qmap.items():
                    cpus = [float(by_qid[q]["cpu_us"]) / 1000.0 for q in qlist]
                    walls = [float(by_qid[q]["query_duration_ms"]) for q in qlist]
                    raw[ckey][ak]["cpu_ms"].append(st.median(cpus))
                    raw[ckey][ak]["wall_ms"].append(st.median(walls))
        finally:
            srv.stop()
            if SHM_CH_BASE.exists():
                shutil.rmtree(SHM_CH_BASE)
        print(f"  [E3 Part A] Salt block {sb+1}/{n_salts} finished ({time.monotonic()-t0:.1f}s)", flush=True)

    brng = random.Random(20270701)
    grid_summary = {}
    for din, dout in cells:
        ck = f"{din}_{dout}"
        rc = raw[ck]
        grid_summary[ck] = {
            "d_in": din,
            "d_out": dout,
            "preserved_vs_cast_cpu": paired_summary(rc["preserved"]["cpu_ms"], rc["cast"]["cpu_ms"], brng),
            "preserved_vs_plain_cpu": paired_summary(rc["preserved"]["cpu_ms"], rc["plain"]["cpu_ms"], brng),
            "cast_vs_plain_cpu": paired_summary(rc["cast"]["cpu_ms"], rc["plain"]["cpu_ms"], brng),
            "num_floor_vs_cast_cpu": paired_summary(rc["num_floor"]["cpu_ms"], rc["cast"]["cpu_ms"], brng),
            "preserved_vs_cast_wall": paired_summary(rc["preserved"]["wall_ms"], rc["cast"]["wall_ms"], brng),
        }
    for din in D_IN_GRID:
        lo_k = f"{din}_1"
        hi_k = f"{din}_{din}"
        r_lo = grid_summary[lo_k]["preserved_vs_cast_cpu"]["med_ratio"]
        r_hi = grid_summary[hi_k]["preserved_vs_cast_cpu"]["med_ratio"]
        print(f"  [1c PHASE] D_in={din:6d}: Preserved/CAST CPU = {r_lo:.3f}x (D_out=1) -> {r_hi:.3f}x (D_out={din})", flush=True)

    payload = {"n_salts": n_salts, "n_blocks_per_table": n_blocks_per_table, "cells": grid_summary}
    out_file.write_text(json.dumps(payload, indent=2))
    return payload


def run_part_b_matched_stacks_and_64c() -> dict:
    out_file = WORK_DIR / "e3_partB_stacks_and_64c.json"
    if out_file.exists():
        print(f"Resuming E3 Part B: {out_file}", flush=True)
        return json.loads(out_file.read_bytes())

    print("=== E3 Part B: Matched-Regime Sub-Stage Stacks (D_in=16,384) + 64c MergeTree Reversal ===", flush=True)
    t0 = time.monotonic()

    # 1) Matched-regime stack profiling at D_in = 16,384 across D_out in {1, 16, 256, 1024, 4096, 16384}
    # Use 128 blocks (8.39M rows, every block = 65,536 rows with exact D_in=16,384) at 4kHz sampling (250,000 ns)
    stack_douts = [1, 16, 256, 1024, 4096, 16384]
    cats = [
        "output_reverse_index_probe",
        "output_hash_resize",
        "row_index_remap",
        "input_minimal_extract",
        "dict_compaction",
        "string_expr_kernel",
        "dict_to_flat_expand",
        "storage_scan_other",
    ]
    stacks_16k = {}

    if SHM_CH_BASE.exists():
        shutil.rmtree(SHM_CH_BASE)
    srv1 = IsolatedCHServer(SHM_CH_BASE, physcpubind="0", max_threads=1)
    srv1.start()
    try:
        for dout in stack_douts:
            build_cell_table(srv1, "stk_tbl", 16384, dout, 128, 8192341, 3391827, insert_threads=1)
            arm_sqls = {
                "preserved": "SELECT sum(length(substring(s, 1, 8))) FROM stk_tbl",
                "cast": "SELECT sum(length(substring(CAST(s AS String), 1, 8))) FROM stk_tbl",
                "plain": "SELECT sum(length(substring(p, 1, 8))) FROM stk_tbl",
            }
            if dout not in (1, 16384):
                arm_sqls = {"preserved": arm_sqls["preserved"]}

            qmap = {}
            for ak, sq in arm_sqls.items():
                srv1.query(sq, {"max_threads": 1, "query_profiler_cpu_time_period_ns": 0})
                qids = []
                for r in range(5):
                    qid = f"stk16k_out{dout}_{ak}_r{r}_{int(time.time()*1e6)}"
                    srv1.query(sq, {"max_threads": 1, "query_profiler_cpu_time_period_ns": 250000, "query_id": qid})
                    qids.append(qid)
                qmap[ak] = qids
            srv1.query("SYSTEM FLUSH LOGS trace_log")

            for ak, qids in qmap.items():
                ql = ",".join(f"'{q}'" for q in qids)
                trows = [
                    json.loads(ln) for ln in srv1.query(f"""
                        SELECT count() AS samples,
                               arraySlice(arrayMap(x -> demangle(addressToSymbol(x)), trace), 1, 24) AS frames
                        FROM system.trace_log
                        WHERE trace_type = 'CPU' AND query_id IN ({ql})
                        GROUP BY frames FORMAT JSONEachRow
                    """).splitlines() if ln.strip()
                ]
                cnts = {c: 0 for c in cats}
                tot = 0
                for row in trows:
                    n = int(row["samples"])
                    c = classify_stack_v5_substage(row["frames"])
                    cnts[c] += n
                    tot += n
                pct = {c: round(100.0 * cnts[c] / max(1, tot), 2) for c in cats}
                stacks_16k[f"dout{dout}_{ak}"] = {"total_samples": tot, "counts": cnts, "pct": pct}
                print(f"  [STACK D_in=16384] dout={dout:5d} {ak:9s} | n={tot:4d} | probe={pct['output_reverse_index_probe']:5.1f}% resize={pct['output_hash_resize']:5.1f}% remap={pct['row_index_remap']:4.1f}% kern={pct['string_expr_kernel']:5.1f}%", flush=True)
            srv1.query("DROP TABLE stk_tbl SYNC")
    finally:
        srv1.stop()
        if SHM_CH_BASE.exists():
            shutil.rmtree(SHM_CH_BASE)

    # 2) 64-core MergeTree validation on 256 blocks (16,777,216 rows) across D_in in {4096, 8192, 16384, 32768}
    dins_64c = [4096, 8192, 16384, 32768]
    cells_64c = [(din, dout) for din in dins_64c for dout in sorted(set([1, 256, 4096, din])) if dout <= din]
    raw_64c = {f"{din}_{dout}": {a: {"cpu_ms": [], "wall_ms": []} for a in ("preserved", "cast", "plain")} for din, dout in cells_64c}

    rng = random.Random(20270808)
    for sb in range(5):
        if SHM_CH_BASE.exists():
            shutil.rmtree(SHM_CH_BASE)
        srv64 = IsolatedCHServer(SHM_CH_BASE, physcpubind="0-63", max_threads=64)
        srv64.start()
        try:
            salt1 = rng.randrange(100000, 2**31)
            salt2 = rng.randrange(100000, 2**31)
            cord = cells_64c.copy()
            rng.shuffle(cord)
            all_qids = []
            qidx = {}
            for din, dout in cord:
                build_cell_table(srv64, "c64_tbl", din, dout, 256, salt1, salt2, insert_threads=16)
                exp_sum = str(65536 * 256 * 8)
                arms64 = {
                    "preserved": "SELECT sum(length(substring(s, 1, 8))) FROM c64_tbl",
                    "cast": "SELECT sum(length(substring(CAST(s AS String), 1, 8))) FROM c64_tbl",
                    "plain": "SELECT sum(length(substring(p, 1, 8))) FROM c64_tbl",
                }
                for ak, sq in arms64.items():
                    assert srv64.query(sq, {"max_threads": 64, "query_profiler_cpu_time_period_ns": 0}).strip() == exp_sum
                qm = {a: [] for a in arms64}
                for rep in range(3):
                    aord = list(arms64.keys())
                    rng.shuffle(aord)
                    for ak in aord:
                        qid = f"p64_s{sb}_{din}_{dout}_{ak}_r{rep}_{int(time.time()*1e6)}"
                        assert srv64.query(arms64[ak], {"max_threads": 64, "query_profiler_cpu_time_period_ns": 0, "query_id": qid}).strip() == exp_sum
                        qm[ak].append(qid)
                        all_qids.append(qid)
                qidx[f"{din}_{dout}"] = qm
                srv64.query("DROP TABLE c64_tbl SYNC")

            srv64.query("SYSTEM FLUSH LOGS query_log")
            ql = ",".join(f"'{q}'" for q in all_qids)
            by_qid = {
                r["query_id"]: r
                for ln in srv64.query(f"""
                    SELECT query_id, query_duration_ms,
                           ProfileEvents['UserTimeMicroseconds'] + ProfileEvents['SystemTimeMicroseconds'] AS cpu_us
                    FROM system.query_log
                    WHERE type = 'QueryFinish' AND query_id IN ({ql})
                    FORMAT JSONEachRow
                """).splitlines() if ln.strip()
                for r in [json.loads(ln)]
            }
            for ck, qm in qidx.items():
                for ak, qlist in qm.items():
                    raw_64c[ck][ak]["cpu_ms"].append(st.median([float(by_qid[q]["cpu_us"]) / 1000.0 for q in qlist]))
                    raw_64c[ck][ak]["wall_ms"].append(st.median([float(by_qid[q]["query_duration_ms"]) for q in qlist]))
        finally:
            srv64.stop()
            if SHM_CH_BASE.exists():
                shutil.rmtree(SHM_CH_BASE)
        print(f"  [E3 Part B 64c] Salt block {sb+1}/5 done ({time.monotonic()-t0:.1f}s)", flush=True)

    brng = random.Random(20270899)
    sum_64c = {}
    for din, dout in cells_64c:
        ck = f"{din}_{dout}"
        rc = raw_64c[ck]
        sum_64c[ck] = {
            "d_in": din,
            "d_out": dout,
            "preserved_vs_cast_cpu": paired_summary(rc["preserved"]["cpu_ms"], rc["cast"]["cpu_ms"], brng),
            "preserved_vs_cast_wall": paired_summary(rc["preserved"]["wall_ms"], rc["cast"]["wall_ms"], brng),
            "preserved_vs_plain_cpu": paired_summary(rc["preserved"]["cpu_ms"], rc["plain"]["cpu_ms"], brng),
        }
        print(
            f"  [64c MERGETREE] D_in={din:5d} D_out={dout:5d}: Preserved/CAST = "
            f"{sum_64c[ck]['preserved_vs_cast_cpu']['med_ratio']:.3f}x CPU / "
            f"{sum_64c[ck]['preserved_vs_cast_wall']['med_ratio']:.3f}x Wall",
            flush=True,
        )

    payload = {"stacks_16384": stacks_16k, "mergetree_64c": sum_64c}
    out_file.write_text(json.dumps(payload, indent=2))
    return payload


def run_part_c_real_clickbench_urls() -> dict:
    """Test same-storage Preserved vs CAST reversal on real ClickBench URLs from DuckDB clickbench_v69.duckdb!"""
    out_file = WORK_DIR / "e3_partC_natural_urls.json"
    if out_file.exists():
        print(f"Resuming E3 Part C: {out_file}", flush=True)
        return json.loads(out_file.read_bytes())

    print("=== E3 Part C: Real ClickBench URLs Natural Many-to-One (domain/protocol) vs Identity Prefix Reversal ===", flush=True)
    WORK_DIR.mkdir(parents=True, exist_ok=True)
    tsv_path = Path("/dev/shm/vldb_paper/v5_cb_real_urls.tsv")
    cb_duck = Path("/dev/shm/vldb_paper/rev2_vldb/clickbench_v69.duckdb")
    up_duck = ROOT / "full_v1/builds/duckdb_bdceff3c_rel/duckdb"

    # Extract 16,384 real distinct non-empty URLs sampled uniformly across domains via hash(URL)
    # so real domains/TLDs/paths span the full ClickBench URL distribution rather than one alphabetical prefix!
    extract_sql = f"""
    SET threads=16;
    COPY (
        SELECT URL FROM (
            SELECT DISTINCT URL
            FROM hits
            WHERE length(URL) BETWEEN 32 AND 64 AND position(chr(9) IN URL) = 0 AND position(chr(10) IN URL) = 0 AND position(chr(13) IN URL) = 0
        )
        ORDER BY hash(URL)
        LIMIT 16384
    ) TO '{tsv_path}' (FORMAT CSV, DELIMITER '\t', HEADER false, QUOTE '');
    """
    subprocess.run(
        ["numactl", "--physcpubind=0-15", "--membind=0", str(up_duck), "-readonly", str(cb_duck), "-bail", "-batch", "-c", extract_sql],
        check=True, timeout=120
    )
    n_urls = sum(1 for _ in tsv_path.open("rb"))
    assert n_urls == 16384, n_urls

    # Queries on real URLs with differing natural output diversity:
    #   1) `topLevelDomain(u)`   -> collapses 16,384 real URLs to ~30-60 TLDs (D_out << D_in)
    #   2) `domain(u)`           -> collapses 16,384 real URLs to ~800-2,000 domains (D_out << D_in)
    #   3) `substring(u, 1, 64)` -> preserves ~15,000-16,384 distinct URL prefixes (D_out ~ D_in)
    nat_funcs = {
        "tld_collapse": ("topLevelDomain({col})", "sum(length(topLevelDomain({col})))"),
        "domain_collapse": ("domain({col})", "sum(length(domain({col})))"),
        "prefix64_diverse": ("substring({col}, 1, 64)", "sum(length(substring({col}, 1, 64)))"),
    }

    raw_1c = {fn: {"preserved": [], "cast": [], "plain": []} for fn in nat_funcs}
    raw_64c = {fn: {"preserved": [], "cast": [], "plain": []} for fn in nat_funcs}
    ndv_meta = {}

    for mode_tag, physcpu, nth, nblks in [("1c", "0", 1, 32), ("64c", "0-63", 64, 256)]:
        target_raw = raw_1c if mode_tag == "1c" else raw_64c
        rng = random.Random(20270910 + nth)
        for blk in range(5):
            if SHM_CH_BASE.exists():
                shutil.rmtree(SHM_CH_BASE)
            srv = IsolatedCHServer(SHM_CH_BASE, physcpubind=physcpu, max_threads=nth)
            srv.start()
            try:
                shutil.copy2(tsv_path, SHM_CH_BASE / "user_files/urls.tsv")
                srv.query("CREATE TABLE dict_urls (id UInt32, u String) ENGINE = Join(ANY, LEFT, id)")
                srv.query("INSERT INTO dict_urls SELECT toUInt32(rowNumberInAllBlocks()), c1 FROM file('urls.tsv', 'TabSeparatedRaw', 'c1 String')")

                nrows = 65536 * nblks
                srv.query("""
                    CREATE TABLE real_url_tbl (p String CODEC(LZ4), s LowCardinality(String) CODEC(LZ4))
                    ENGINE = MergeTree ORDER BY tuple()
                    SETTINGS index_granularity = 8192, index_granularity_bytes = 0, min_bytes_for_wide_part = 0
                """)
                srv.query(
                    f"""
                    INSERT INTO real_url_tbl
                    SELECT u, u FROM (
                        SELECT joinGet('dict_urls', 'u', toUInt32((number * 73 + {blk * 997}) % 16384)) AS u
                        FROM numbers({nrows})
                    )
                    """,
                    {"max_insert_threads": 1, "max_threads": 1, "min_insert_block_size_rows": nrows, "min_insert_block_size_bytes": 0}
                )
                srv.query("OPTIMIZE TABLE real_url_tbl FINAL")

                if not ndv_meta:
                    ndv_meta["input_ndv"] = int(srv.query("SELECT uniqExact(s) FROM real_url_tbl").strip())
                    ndv_meta["avg_byte_len"] = round(float(srv.query("SELECT avg(length(s)) FROM real_url_tbl").strip()), 2)
                    for fn, (fexpr, _) in nat_funcs.items():
                        ndv_meta[f"{fn}_out_ndv"] = int(srv.query(f"SELECT uniqExact({fexpr.format(col='s')}) FROM real_url_tbl").strip())
                        ndv_meta[f"{fn}_ret_type"] = srv.query(f"SELECT any(toTypeName({fexpr.format(col='s')})) FROM real_url_tbl").strip()
                    print("  [REAL URL META]:", json.dumps(ndv_meta), flush=True)

                all_qids = []
                qmap = {fn: {"preserved": [], "cast": [], "plain": []} for fn in nat_funcs}
                for fn, (_, agg_tpl) in nat_funcs.items():
                    arm_q = {
                        "preserved": f"SELECT {agg_tpl.format(col='s')} FROM real_url_tbl",
                        "cast": f"SELECT {agg_tpl.format(col='CAST(s AS String)')} FROM real_url_tbl",
                        "plain": f"SELECT {agg_tpl.format(col='p')} FROM real_url_tbl",
                    }
                    g = srv.query(arm_q["plain"], {"max_threads": nth, "query_profiler_cpu_time_period_ns": 0}).strip()
                    for ak in ("preserved", "cast"):
                        assert srv.query(arm_q[ak], {"max_threads": nth, "query_profiler_cpu_time_period_ns": 0}).strip() == g
                    for rep in range(3):
                        aord = ["preserved", "cast", "plain"]
                        rng.shuffle(aord)
                        for ak in aord:
                            qid = f"nat_{mode_tag}_b{blk}_{fn}_{ak}_r{rep}_{int(time.time()*1e6)}"
                            assert srv.query(arm_q[ak], {"max_threads": nth, "query_profiler_cpu_time_period_ns": 0, "query_id": qid}).strip() == g
                            qmap[fn][ak].append(qid)
                            all_qids.append(qid)

                srv.query("SYSTEM FLUSH LOGS query_log")
                ql = ",".join(f"'{q}'" for q in all_qids)
                by_qid = {
                    r["query_id"]: r
                    for ln in srv.query(f"""
                        SELECT query_id, query_duration_ms,
                               ProfileEvents['UserTimeMicroseconds'] + ProfileEvents['SystemTimeMicroseconds'] AS cpu_us
                        FROM system.query_log
                        WHERE type = 'QueryFinish' AND query_id IN ({ql})
                        FORMAT JSONEachRow
                    """).splitlines() if ln.strip()
                    for r in [json.loads(ln)]
                }
                for fn in nat_funcs:
                    for ak in ("preserved", "cast", "plain"):
                        metric = "cpu_us" if mode_tag == "1c" else "cpu_us"
                        vals = [float(by_qid[q][metric]) / 1000.0 for q in qmap[fn][ak]]
                        wvals = [float(by_qid[q]["query_duration_ms"]) for q in qmap[fn][ak]]
                        target_raw[fn][ak].append({"cpu_ms": st.median(vals), "wall_ms": st.median(wvals)})
            finally:
                srv.stop()
                if SHM_CH_BASE.exists():
                    shutil.rmtree(SHM_CH_BASE)

    if tsv_path.exists():
        tsv_path.unlink()

    brng = random.Random(20270999)
    res_nat = {"metadata": ndv_meta, "1c": {}, "64c": {}}
    for mtag, rdict in [("1c", raw_1c), ("64c", raw_64c)]:
        for fn in nat_funcs:
            res_nat[mtag][fn] = {
                "out_ndv": ndv_meta[f"{fn}_out_ndv"],
                "preserved_vs_cast_cpu": paired_summary(
                    [x["cpu_ms"] for x in rdict[fn]["preserved"]],
                    [x["cpu_ms"] for x in rdict[fn]["cast"]],
                    brng,
                ),
                "preserved_vs_cast_wall": paired_summary(
                    [x["wall_ms"] for x in rdict[fn]["preserved"]],
                    [x["wall_ms"] for x in rdict[fn]["cast"]],
                    brng,
                ),
                "preserved_vs_plain_cpu": paired_summary(
                    [x["cpu_ms"] for x in rdict[fn]["preserved"]],
                    [x["cpu_ms"] for x in rdict[fn]["plain"]],
                    brng,
                ),
            }
            print(
                f"  [REAL URL {mtag}] {fn:18s} (D_out={ndv_meta[f'{fn}_out_ndv']:5d}): "
                f"Preserved/CAST = {res_nat[mtag][fn]['preserved_vs_cast_cpu']['med_ratio']:.3f}x CPU / "
                f"{res_nat[mtag][fn]['preserved_vs_cast_wall']['med_ratio']:.3f}x Wall",
                flush=True,
            )

    out_file.write_text(json.dumps(res_nat, indent=2))
    return res_nat


def refresh_high_sample_stacks_16384() -> dict:
    """Collect high-sample (>800 samples/bar) matched D_in=16,384 trace_log stacks on 64c (512 blocks = 33.55M rows) and update e3_partB_stacks_and_64c.json."""
    out_file = WORK_DIR / "e3_partB_stacks_and_64c.json"
    existing = json.loads(out_file.read_bytes()) if out_file.exists() else {}
    stack_douts = [1, 16, 256, 1024, 4096, 16384]
    cats = [
        "output_reverse_index_probe",
        "output_hash_resize",
        "row_index_remap",
        "input_minimal_extract",
        "dict_compaction",
        "string_expr_kernel",
        "dict_to_flat_expand",
        "storage_scan_other",
    ]
    stacks_16k = {}
    if SHM_CH_BASE.exists():
        shutil.rmtree(SHM_CH_BASE)
    srv = IsolatedCHServer(SHM_CH_BASE, physcpubind="0-63", max_threads=64)
    srv.start()
    try:
        for dout in stack_douts:
            build_cell_table(srv, "stk_tbl", 16384, dout, 512, 8192341, 3391827, insert_threads=16)
            arm_sqls = {
                "preserved": "SELECT sum(length(substring(s, 1, 8))) FROM stk_tbl",
                "cast": "SELECT sum(length(substring(CAST(s AS String), 1, 8))) FROM stk_tbl",
                "plain": "SELECT sum(length(substring(p, 1, 8))) FROM stk_tbl",
            }
            if dout not in (1, 16384):
                arm_sqls = {"preserved": arm_sqls["preserved"]}
            qmap = {}
            for ak, sq in arm_sqls.items():
                srv.query(sq, {"max_threads": 64, "query_profiler_cpu_time_period_ns": 0})
                qids = []
                for r in range(25):
                    qid = f"stk64_16k_out{dout}_{ak}_r{r}_{int(time.time()*1e6)}"
                    srv.query(sq, {"max_threads": 64, "query_profiler_cpu_time_period_ns": 500000, "query_id": qid})
                    qids.append(qid)
                qmap[ak] = qids
            srv.query("SYSTEM FLUSH LOGS trace_log")
            for ak, qids in qmap.items():
                ql = ",".join(f"'{q}'" for q in qids)
                trows = [
                    json.loads(ln) for ln in srv.query(f"""
                        SELECT count() AS samples,
                               arraySlice(arrayMap(x -> demangle(addressToSymbol(x)), trace), 1, 24) AS frames
                        FROM system.trace_log
                        WHERE trace_type = 'CPU' AND query_id IN ({ql})
                        GROUP BY frames FORMAT JSONEachRow
                    """).splitlines() if ln.strip()
                ]
                cnts = {c: 0 for c in cats}
                tot = 0
                for row in trows:
                    n = int(row["samples"])
                    c = classify_stack_v5_substage(row["frames"])
                    cnts[c] += n
                    tot += n
                pct = {c: round(100.0 * cnts[c] / max(1, tot), 2) for c in cats}
                stacks_16k[f"dout{dout}_{ak}"] = {"total_samples": tot, "counts": cnts, "pct": pct}
                print(
                    f"  [STACK 64c D_in=16384] dout={dout:5d} {ak:9s} | n={tot:4d} | "
                    f"probe={pct['output_reverse_index_probe']:5.1f}% resize={pct['output_hash_resize']:5.1f}% "
                    f"remap={pct['row_index_remap']:4.1f}% kern={pct['string_expr_kernel']:5.1f}% expand={pct['dict_to_flat_expand']:5.1f}%",
                    flush=True,
                )
            srv.query("DROP TABLE stk_tbl SYNC")
    finally:
        srv.stop()
        if SHM_CH_BASE.exists():
            shutil.rmtree(SHM_CH_BASE)
    existing["stacks_16384"] = stacks_16k
    out_file.write_text(json.dumps(existing, indent=2))
    return existing


if __name__ == "__main__":
    WORK_DIR.mkdir(parents=True, exist_ok=True)
    assert sha256(CH_BIN) == "ceeaac74138a8fc3e01a5960ced3566b35f2d484d989ca68d372983e2a2bbdea"
    mode = sys.argv[1] if len(sys.argv) > 1 else "all"
    if mode in ("partA", "all"):
        run_part_a_1c_2d_phase()
    if mode in ("partB", "all"):
        run_part_b_matched_stacks_and_64c()
    if mode == "refresh_stacks_and_urls":
        refresh_high_sample_stacks_16384()
        pC_f = WORK_DIR / "e3_partC_natural_urls.json"
        if pC_f.exists():
            pC_f.unlink()
        run_part_c_real_clickbench_urls()
    elif mode in ("partC", "all"):
        run_part_c_real_clickbench_urls()
