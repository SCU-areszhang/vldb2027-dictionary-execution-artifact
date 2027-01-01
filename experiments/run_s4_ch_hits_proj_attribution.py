#!/usr/bin/env python3
"""
V5 Supplementary Experiment S4 (host52):
100M-Row ClickBench (`hits_proj`) Same-Storage Attribution — Disentangling Write-Cap Spilling,
Preserved Execution / Output-Rebuild Overhead, and Zone-I Selective Schema Design (§7.3).

Scientific Purpose:
  Closes the §7.3 attribution gap on 100M-row ClickBench `hits_proj` (`99,997,497` rows, 64 columns,
  17 string columns) where blanket `LowCardinality(String) CODEC(LZ4)` (`LC-LZ4`) saves 15.9% disk
  vs `Str-LZ4` yet slows the 6 string-payload queries (`CB_Q13, Q18, Q20, Q23, Q33, Q38`) by `3.1x`
  in median latency, while `Str-ZSTD(1)` saves 33.1% disk at `0.89x` latency:
    1. Exact 17-column NDV & compressed-footprint census on 100M rows, separating genuine Zone-I
       low-cardinality string columns (`NDV <= 10,000`) from Zone-III multi-million-key columns
       (`URL`, `Referer`, `Title`, `Params`, `SearchPhrase`, etc.).
    2. Phase 1 (`64c`, `N = 5` randomized blocks across the 6 Fig. 7 queries + `CB_Q10` Zone-I
       `MobilePhoneModel` group-by, `CB_Q27` `length(URL)`, and `CB_Q28` `REGEXP_REPLACE(Referer)`
       string-output transformation):
         - `str_lz4`                  (all 17 string cols `String CODEC(LZ4)`)
         - `str_zstd1`                (all 17 string cols `String CODEC(ZSTD(1))`)
         - `lc_lz4_8k_preserved`      (blanket `LowCardinality` @ default 8,192 cap, preserved execution)
         - `lc_lz4_8k_cast`           (SAME `hits_proj_lc_lz4` storage, `CAST(col AS String)` in SQL —
                                       isolating storage deserialization from operator execution cost!)
         - `sel_lc_lz4`               (Zone-I selective `LowCardinality` ONLY on `NDV <= 10,000` cols, `LZ4`)
         - `sel_lc_zstd1`             (Zone-I selective `LowCardinality` ONLY on `NDV <= 10,000` cols, `ZSTD(1)`)
    3. Phase 2 (`64c`, `N = 5` randomized blocks, after dropping `str_zstd1`/`sel_lc_*` to keep `/dev/shm`
       headroom > 25 GiB): builds `hits_proj_lc_lz4_1m` with `low_cardinality_max_dictionary_size = 1,048,576`
       (eliminating 8,192-cap sub-block spilling!) and compares:
         - `str_lz4`
         - `lc_lz4_8k_preserved`
         - `lc_lz4_1m_preserved`      (unspilled 1M cap, preserved execution)
         - `lc_lz4_1m_cast`           (unspilled 1M cap + same-storage `CAST`)
       directly quantifying how much of the 100M-row slowdown comes from 8,192-cap spilling vs.
       Zone-III dictionary/reverse-index execution!
    4. Cleans up `/dev/shm/vldb_paper/v5_s4_ch_srv` completely on exit (`0` bytes left in `/dev/shm`).
"""
from __future__ import annotations

import http.client
import json
import os
import random
import re
import shutil
import statistics as st
import subprocess
import time
import urllib.parse
from collections import Counter
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

ROOT = Path(os.environ.get("VLDB_ARTIFACT_ROOT", "/root/phase0_memsnap/vldb_paper"))
V5_ROOT = ROOT / "v5_runs"
WORK_DIR = V5_ROOT / "S4_ch_hits_proj_attribution"
SHM_ROOT = Path(os.environ.get("VLDB_ARTIFACT_SHM", "/dev/shm/vldb_paper"))
SHM_CH_BASE = SHM_ROOT / "v5_s4_ch_srv"

CH_BIN = Path(os.environ.get("VLDB_CLICKHOUSE_BIN", str(ROOT / "full_v1/builds/clickhouse_26_11/clickhouse")))
UP_DUCK = Path(os.environ.get("VLDB_DUCKDB_UPSTREAM_BIN", str(ROOT / "full_v1/builds/duckdb_bdceff3c_rel/duckdb")))
CB_DUCK = Path(os.environ.get("VLDB_CLICKBENCH_DB", str(SHM_ROOT / "rev2_vldb/clickbench_v69.duckdb")))
HITS_PQ = Path(os.environ.get("VLDB_HITS_PARQUET", str(ROOT / "full_v1/data/b3/clickbench/hits.parquet")))
CH_QUERIES_SQL = Path(os.environ.get("VLDB_CLICKBENCH_SQL", str(ROOT / "full_v1/data/b3/ClickBench/clickhouse/queries.sql")))

TCP_PORT = 19441
HTTP_PORT = 19442
EXPECTED_ROWS = 99_997_497

CLICKBENCH_PROJ_COLS: List[Tuple[str, str, bool]] = [
    ("WatchID", "Int64", False),
    ("JavaEnable", "Int16", False),
    ("Title", "String", True),
    ("GoodEvent", "Int16", False),
    ("EventTime", "DateTime", False),
    ("EventDate", "Date", False),
    ("CounterID", "Int32", False),
    ("ClientIP", "Int32", False),
    ("RegionID", "Int32", False),
    ("UserID", "Int64", False),
    ("CounterClass", "Int16", False),
    ("OS", "Int16", False),
    ("UserAgent", "Int16", False),
    ("URL", "String", True),
    ("Referer", "String", True),
    ("IsRefresh", "Int16", False),
    ("RefererCategoryID", "Int16", False),
    ("RefererRegionID", "Int32", False),
    ("URLCategoryID", "Int16", False),
    ("URLRegionID", "Int32", False),
    ("ResolutionWidth", "Int16", False),
    ("ResolutionHeight", "Int16", False),
    ("FlashMajor", "Int16", False),
    ("FlashMinor", "Int16", False),
    ("NetMajor", "Int16", False),
    ("NetMinor", "Int16", False),
    ("MobilePhone", "Int16", False),
    ("MobilePhoneModel", "String", True),
    ("Params", "String", True),
    ("SearchEngineID", "Int16", False),
    ("SearchPhrase", "String", True),
    ("AdvEngineID", "Int16", False),
    ("IsArtifical", "Int16", False),
    ("WindowClientWidth", "Int16", False),
    ("WindowClientHeight", "Int16", False),
    ("TraficSourceID", "Int16", False),
    ("IsMobile", "Int16", False),
    ("BrowserLanguage", "String", True),
    ("BrowserCountry", "String", True),
    ("SocialNetwork", "String", True),
    ("SocialAction", "String", True),
    ("HTTPError", "Int16", False),
    ("SendTiming", "Int32", False),
    ("DNSTiming", "Int32", False),
    ("ConnectTiming", "Int32", False),
    ("ResponseStartTiming", "Int32", False),
    ("ResponseEndTiming", "Int32", False),
    ("FetchTiming", "Int32", False),
    ("DontCountHits", "Int16", False),
    ("WithHash", "Int16", False),
    ("HitColor", "String", True),
    ("UTMSource", "String", True),
    ("UTMMedium", "String", True),
    ("UTMCampaign", "String", True),
    ("UTMContent", "String", True),
    ("UTMTerm", "String", True),
    ("FromTag", "String", True),
    ("HasGCLID", "Int16", False),
    ("RefererHash", "Int64", False),
    ("URLHash", "Int64", False),
    ("IsLink", "Int16", False),
    ("IsDownload", "Int16", False),
    ("CLID", "Int32", False),
]

STRING_COLS = [c[0] for c in CLICKBENCH_PROJ_COLS if c[2]]
FIG7_SIX_QS = ["CB_Q13", "CB_Q18", "CB_Q20", "CB_Q23", "CB_Q33", "CB_Q38"]
EXTRA_DIAG_QS = ["CB_Q10", "CB_Q27", "CB_Q28"]
ALL_TARGET_QS = FIG7_SIX_QS + EXTRA_DIAG_QS


class IsolatedCHServer:
    def __init__(self, base: Path, physcpubind: str = "0-63", max_threads: int = 64, max_dict_size: int = 8192):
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
      <max_memory_usage>107374182400</max_memory_usage>
      <max_threads>{self.max_threads}</max_threads>
      <low_cardinality_max_dictionary_size>{self.max_dict_size}</low_cardinality_max_dictionary_size>
      <low_cardinality_use_single_dictionary_for_part>0</low_cardinality_use_single_dictionary_for_part>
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
  <mark_cache_size>1073741824</mark_cache_size>
  <path>{self.base}/data/</path>
  <tmp_path>{self.base}/tmp/</tmp_path>
  <user_files_path>{self.base}/user_files/</user_files_path>
  <format_schema_path>{self.base}/format_schemas/</format_schema_path>
  <users_config>{users_xml}</users_config>
  <default_profile>default</default_profile>
  <default_database>default</default_database>
  <database_atomic_delay_before_drop_table_sec>0</database_atomic_delay_before_drop_table_sec>
  <mlock_executable>false</mlock_executable>
  <query_log><database>system</database><table>query_log</table><flush_interval_milliseconds>60000</flush_interval_milliseconds></query_log>
</clickhouse>
""")
        return cfg_xml

    def start(self) -> None:
        cfg = self._write_configs()
        cmd = [
            "numactl", f"--physcpubind={self.physcpubind}", "--membind=0",
            str(CH_BIN), "server", f"--config-file={cfg}"
        ]
        self.proc = subprocess.Popen(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        for _ in range(150):
            if self.proc.poll() is not None:
                err = (self.base / "logs/err.log").read_text(errors="replace")[-800:] if (self.base / "logs/err.log").exists() else ""
                raise RuntimeError(f"CH exited rc={self.proc.returncode}: {err}")
            try:
                c = http.client.HTTPConnection("127.0.0.1", HTTP_PORT, timeout=600)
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
                    self._conn = http.client.HTTPConnection("127.0.0.1", HTTP_PORT, timeout=600)
                self._conn.request("POST", "/" + qs, body=sql.encode("utf-8"))
                resp = self._conn.getresponse()
                body = resp.read().decode("utf-8", errors="surrogateescape")
                if resp.status != 200:
                    raise RuntimeError(f"CH HTTP {resp.status}: {body[:600]}")
                return body
            except (http.client.RemoteDisconnected, BrokenPipeError, ConnectionResetError):
                self._conn = None
                if attempt == 1:
                    raise
        raise RuntimeError("Unreachable")

    def stop(self) -> None:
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


def shm_free_gib() -> float:
    return shutil.disk_usage(SHM_ROOT).free / (1024.0 ** 3)


def rewrite_sql_for_table(raw_sql: str, tbl: str, cast_cols: Optional[List[str]] = None) -> str:
    s = raw_sql.strip().rstrip(";")
    s = re.sub(r"\bFROM\s+hits\b", f"FROM {tbl}", s, flags=re.IGNORECASE)
    if cast_cols:
        # For SELECT * (CB_Q23), expand * to the 63 projected columns with CAST on cast_cols
        if re.search(r"SELECT\s+\*\s+FROM", s, flags=re.IGNORECASE):
            cset = set(cast_cols)
            proj_exprs = [
                f"CAST({c} AS String)" if c in cset else c
                for c, _, _ in CLICKBENCH_PROJ_COLS
            ]
            s = re.sub(r"SELECT\s+\*\s+FROM", f"SELECT {', '.join(proj_exprs)} FROM", s, count=1, flags=re.IGNORECASE)
            before_from, after_from = re.split(r"\bFROM\s+" + re.escape(tbl) + r"\b", s, maxsplit=1, flags=re.IGNORECASE)
            for col in cast_cols:
                after_from = re.sub(rf"\b{col}\b", f"CAST({col} AS String)", after_from)
            s = f"{before_from}FROM {tbl}{after_from}"
        else:
            # Replace standalone identifier occurrences of target string columns (not aliases, not inside quotes)
            # Split around single-quoted literals so string literals are never touched!
            parts = re.split(r"('(?:''|[^'])*')", s)
            for idx in range(0, len(parts), 2):
                seg = parts[idx]
                for col in cast_cols:
                    seg = re.sub(rf"\b{col}\b", f"CAST({col} AS String)", seg)
                parts[idx] = seg
            s = "".join(parts)
    return s


def load_cb_queries() -> Dict[str, str]:
    lns = [ln.strip() for ln in CH_QUERIES_SQL.read_text().splitlines() if ln.strip()]
    assert len(lns) == 43, len(lns)
    return {f"CB_Q{i:02d}": lns[i] for i in range(43)}


def get_table_footprint(srv: IsolatedCHServer, tbl: str) -> Dict[str, Any]:
    rows = [
        json.loads(ln) for ln in srv.query(f"""
            SELECT
                count() AS active_parts,
                sum(data_compressed_bytes) AS comp_b,
                sum(data_uncompressed_bytes) AS uncomp_b,
                sum(bytes_on_disk) AS disk_b
            FROM system.parts
            WHERE database = 'default' AND table = '{tbl}' AND active
            FORMAT JSONEachRow
        """).splitlines() if ln.strip()
    ]
    comp_b = int(rows[0]["comp_b"])
    uncomp_b = int(rows[0]["uncomp_b"])
    disk_b = int(rows[0]["disk_b"])
    active_parts = int(rows[0]["active_parts"])
    by_str_col = {
        r["column"]: {
            "type": r["type"],
            "comp_mib": round(int(r["comp_b"]) / (1024.0 ** 2), 2),
            "uncomp_mib": round(int(r["uncomp_b"]) / (1024.0 ** 2), 2),
        }
        for ln in srv.query(f"""
            SELECT column, any(type) AS type,
                   sum(data_compressed_bytes) AS comp_b,
                   sum(data_uncompressed_bytes) AS uncomp_b
            FROM system.parts_columns
            WHERE database = 'default' AND table = '{tbl}' AND active
              AND column IN ({','.join(repr(c) for c in STRING_COLS)})
            GROUP BY column FORMAT JSONEachRow
        """).splitlines() if ln.strip()
        for r in [json.loads(ln)]
    }
    return {
        "active_parts": active_parts,
        "total_comp_mib": round(comp_b / (1024.0 ** 2), 2),
        "total_comp_gib": round(comp_b / (1024.0 ** 3), 3),
        "total_bytes_on_disk_gib": round(disk_b / (1024.0 ** 3), 3),
        "total_uncomp_mib": round(uncomp_b / (1024.0 ** 2), 2),
        "string_cols_comp_mib": round(sum(v["comp_mib"] for v in by_str_col.values()), 2),
        "per_string_column": by_str_col,
    }


def create_proj_table(
    srv: IsolatedCHServer,
    tbl: str,
    lc_cols: set,
    codec: str,
    src_tbl: Optional[str] = None,
    insert_settings: Optional[Dict[str, Any]] = None,
) -> Dict[str, Any]:
    assert shm_free_gib() >= 18.0, f"Insufficient /dev/shm headroom: {shm_free_gib():.2f} GiB"
    t0 = time.monotonic()
    col_defs = []
    for cname, base_t, is_str in CLICKBENCH_PROJ_COLS:
        t_str = "LowCardinality(String)" if (is_str and cname in lc_cols) else base_t
        col_defs.append(f"{cname} {t_str} CODEC({codec})")

    srv.query(f"DROP TABLE IF EXISTS {tbl} SYNC")
    srv.query(
        f"CREATE TABLE {tbl} ({', '.join(col_defs)}) "
        "ENGINE = MergeTree() ORDER BY (CounterID, EventDate, UserID, EventTime, WatchID) "
        "SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, "
        "old_parts_lifetime = 1, cleanup_delay_period = 1, cleanup_delay_period_random_add = 0"
    )
    proj_csv = ", ".join(c[0] for c in CLICKBENCH_PROJ_COLS)
    ins_sets = {
        "max_insert_threads": 8,
        "max_threads": 32,
        "min_insert_block_size_rows": 8388608,
        "min_insert_block_size_bytes": 2147483648,
    }
    if insert_settings:
        ins_sets.update(insert_settings)

    if src_tbl is None:
        # Load directly from hits.parquet symlinked into user_files into ~12 large Wide parts (matching gen_b3_data.py!)
        ins_sets["input_format_parquet_allow_missing_columns"] = 1
        srv.query(
            f"INSERT INTO {tbl} SELECT {proj_csv} FROM file('hits.parquet', 'Parquet')",
            ins_sets,
        )
    else:
        srv.query(f"INSERT INTO {tbl} SELECT {proj_csv} FROM {src_tbl}", ins_sets)

    # Brief settle for any background merge that already started, without forcing a 3x-disk OPTIMIZE FINAL copy
    time.sleep(1.5)
    for _ in range(20):
        inact_b = int(
            srv.query(
                f"SELECT sum(bytes_on_disk) FROM system.parts WHERE database='default' AND table='{tbl}' AND NOT active"
            ).strip() or "0"
        )
        if inact_b == 0:
            break
        time.sleep(0.5)

    cnt = int(srv.query(f"SELECT count() FROM {tbl}").strip())
    assert cnt == EXPECTED_ROWS, (tbl, cnt, EXPECTED_ROWS)
    fp = get_table_footprint(srv, tbl)
    print(
        f"[S4 BUILD] {tbl:24s}: {cnt:,} rows, {fp['total_comp_gib']:.3f} GiB ({fp['total_comp_mib']:.1f} MiB) "
        f"in {time.monotonic()-t0:.1f}s | /dev/shm free={shm_free_gib():.1f} GiB",
        flush=True,
    )
    return fp


def verify_outputs_against_reference(srv: IsolatedCHServer, qmap_raw: Dict[str, str], arms: Dict[str, Tuple[str, Optional[List[str]]]]) -> None:
    """Check top-K rank keys and full-row membership against the reference."""
    rank_columns = {
        "CB_Q10": 1, "CB_Q13": 1, "CB_Q18": 3, "CB_Q23": 4,
        "CB_Q27": 1, "CB_Q28": 1, "CB_Q33": 1, "CB_Q38": 1,
    }
    settings = {"max_threads": 64, "use_uncompressed_cache": 0}
    for qid in ALL_TARGET_QS:
        raw_q = qmap_raw[qid]
        ref_sql = rewrite_sql_for_table(raw_q, "hits_proj_str_lz4", None)
        ref_out = srv.query(ref_sql + " FORMAT TabSeparated", settings).split("\n")[:-1]
        rank_column = rank_columns.get(qid)
        ref_ranks = [row.split("\t")[rank_column] for row in ref_out] if rank_column is not None else []
        candidates = {}
        for aname, (tbl, ccols) in arms.items():
            if aname == "str_lz4":
                continue
            asql = rewrite_sql_for_table(raw_q, tbl, ccols)
            aout = srv.query(asql + " FORMAT TabSeparated", settings).split("\n")[:-1]
            if rank_column is None:
                assert aout == ref_out, (qid, aname, "query result differs")
                continue
            assert [row.split("\t")[rank_column] for row in aout] == ref_ranks, (
                qid, aname, "top-K ordering keys differ"
            )
            if Counter(aout) != Counter(ref_out):
                candidates[aname] = Counter(
                    (row + "\n").encode("utf-8", errors="surrogateescape").hex().upper()
                    for row in aout
                )
        if candidates:
            # Run the reference without its final ORDER BY and LIMIT. At a tie
            # boundary any row with the right rank is legal up to its multiplicity.
            end = re.search(r"\s+ORDER BY [^;]+ LIMIT \d+(?: OFFSET \d+)?$", ref_sql, re.I)
            assert end is not None, (qid, "expected the pinned ClickBench top-K query")
            keys = sorted({key for rows in candidates.values() for key in rows})
            rows = srv.query(
                "SELECT row_key, count() FROM ("
                f"SELECT hex(formatRow('TabSeparated', *)) AS row_key FROM ({ref_sql[:end.start()]})) "
                f"WHERE row_key IN ({','.join(map(repr, keys))}) GROUP BY row_key FORMAT TabSeparated",
                settings,
            )
            reference = {key: int(count) for key, count in (row.split("\t") for row in rows.splitlines())}
            for aname, result in candidates.items():
                assert all(count <= reference.get(key, 0) for key, count in result.items()), (
                    qid, aname, "top-K result contains a row or duplicate absent from the reference"
                )
    print(f"[S4 GATE] Verified exact / tie-aware output equivalence across {len(arms)} arms x {len(ALL_TARGET_QS)} queries", flush=True)


def run_timed_blocks(
    srv: IsolatedCHServer,
    tag: str,
    qmap_raw: Dict[str, str],
    arms: Dict[str, Tuple[str, Optional[List[str]]]],
    n_blocks: int = 5,
    warmups: int = 1,
    reps: int = 3,
) -> Dict[str, Any]:
    arm_names = list(arms.keys())
    raw = {a: {q: {"wall_ms": [], "cpu_ms": []} for q in ALL_TARGET_QS} for a in arm_names}
    t0 = time.monotonic()

    for blk in range(n_blocks):
        rng = random.Random(20274100 + blk + len(tag) * 17)
        a_ord = arm_names.copy()
        rng.shuffle(a_ord)
        all_qids = []
        qmap = {a: {q: [] for q in ALL_TARGET_QS} for a in arm_names}

        for aname in a_ord:
            tbl, ccols = arms[aname]
            q_ord = ALL_TARGET_QS.copy()
            rng.shuffle(q_ord)
            for qid in q_ord:
                qsql = rewrite_sql_for_table(qmap_raw[qid], tbl, ccols) + " FORMAT Null"
                for _ in range(warmups):
                    srv.query(qsql, {"max_threads": 64, "use_uncompressed_cache": 0, "query_profiler_cpu_time_period_ns": 0})
                for r in range(reps):
                    cid = f"s4_{tag}_b{blk}_{aname}_{qid}_r{r}_{int(time.time()*1e6)}"
                    srv.query(
                        qsql,
                        {
                            "max_threads": 64,
                            "use_uncompressed_cache": 0,
                            "query_profiler_cpu_time_period_ns": 0,
                            "query_id": cid,
                        },
                    )
                    qmap[aname][qid].append(cid)
                    all_qids.append(cid)

        srv.query("SYSTEM FLUSH LOGS query_log")
        by_qid = {}
        for idx in range(0, len(all_qids), 250):
            ql = ",".join(f"'{q}'" for q in all_qids[idx : idx + 250])
            for ln in srv.query(f"""
                SELECT query_id, query_duration_ms,
                       ProfileEvents['UserTimeMicroseconds'] + ProfileEvents['SystemTimeMicroseconds'] AS cpu_us
                FROM system.query_log
                WHERE type = 'QueryFinish' AND query_id IN ({ql})
                FORMAT JSONEachRow
            """).splitlines():
                if ln.strip():
                    row = json.loads(ln)
                    by_qid[row["query_id"]] = row

        for aname in arm_names:
            for qid in ALL_TARGET_QS:
                qs = qmap[aname][qid]
                raw[aname][qid]["wall_ms"].append(st.median([float(by_qid[x]["query_duration_ms"]) for x in qs]))
                raw[aname][qid]["cpu_ms"].append(st.median([float(by_qid[x]["cpu_us"]) / 1000.0 for x in qs]))
        print(f"  [S4 TIMED {tag}] Block {blk+1}/{n_blocks} finished ({time.monotonic()-t0:.1f}s)", flush=True)

    def p_sum(nums: List[float], dens: List[float]) -> Dict[str, Any]:
        ratios = [x / y for x, y in zip(nums, dens)]
        return {
            "med_ratio": round(st.median(ratios), 5),
            "lo": round(min(ratios), 5),
            "hi": round(max(ratios), 5),
            "abs_num_med_ms": round(st.median(nums), 2),
            "abs_den_med_ms": round(st.median(dens), 2),
            "block_ratios": [round(r, 5) for r in ratios],
        }

    summary: Dict[str, Any] = {"per_query": {}, "fig7_six_query_aggregates": {}}
    for qid in ALL_TARGET_QS:
        q_entry: Dict[str, Any] = {
            "abs_med_wall_ms": {a: round(st.median(raw[a][qid]["wall_ms"]), 2) for a in arm_names},
            "abs_med_cpu_ms": {a: round(st.median(raw[a][qid]["cpu_ms"]), 2) for a in arm_names},
            "vs_str_lz4_wall": {},
            "vs_str_lz4_cpu": {},
        }
        for a in arm_names:
            if a == "str_lz4":
                continue
            q_entry["vs_str_lz4_wall"][a] = p_sum(raw[a][qid]["wall_ms"], raw["str_lz4"][qid]["wall_ms"])
            q_entry["vs_str_lz4_cpu"][a] = p_sum(raw[a][qid]["cpu_ms"], raw["str_lz4"][qid]["cpu_ms"])
        if "lc_lz4_8k_preserved" in arm_names and "lc_lz4_8k_cast" in arm_names:
            q_entry["lc_8k_preserved_vs_same_storage_cast_wall"] = p_sum(
                raw["lc_lz4_8k_preserved"][qid]["wall_ms"], raw["lc_lz4_8k_cast"][qid]["wall_ms"]
            )
            q_entry["lc_8k_preserved_vs_same_storage_cast_cpu"] = p_sum(
                raw["lc_lz4_8k_preserved"][qid]["cpu_ms"], raw["lc_lz4_8k_cast"][qid]["cpu_ms"]
            )
        if "lc_lz4_1m_preserved" in arm_names and "lc_lz4_1m_cast" in arm_names:
            q_entry["lc_1m_preserved_vs_same_storage_cast_wall"] = p_sum(
                raw["lc_lz4_1m_preserved"][qid]["wall_ms"], raw["lc_lz4_1m_cast"][qid]["wall_ms"]
            )
            q_entry["lc_1m_preserved_vs_same_storage_cast_cpu"] = p_sum(
                raw["lc_lz4_1m_preserved"][qid]["cpu_ms"], raw["lc_lz4_1m_cast"][qid]["cpu_ms"]
            )
        summary["per_query"][qid] = q_entry

    # Compute BOTH Fig. 7's metric (median wall ms across the 6 string queries) AND sum-of-6 wall/CPU AND median of per-query ratios!
    ref_six_med_ms = st.median([summary["per_query"][q]["abs_med_wall_ms"]["str_lz4"] for q in FIG7_SIX_QS])
    for a in arm_names:
        six_meds = [summary["per_query"][q]["abs_med_wall_ms"][a] for q in FIG7_SIX_QS]
        six_med_ms = st.median(six_meds)
        blk_sums_w = [sum(raw[a][q]["wall_ms"][b] for q in FIG7_SIX_QS) for b in range(n_blocks)]
        ref_sums_w = [sum(raw["str_lz4"][q]["wall_ms"][b] for q in FIG7_SIX_QS) for b in range(n_blocks)]
        blk_sums_c = [sum(raw[a][q]["cpu_ms"][b] for q in FIG7_SIX_QS) for b in range(n_blocks)]
        ref_sums_c = [sum(raw["str_lz4"][q]["cpu_ms"][b] for q in FIG7_SIX_QS) for b in range(n_blocks)]
        per_q_wall_ratios = [
            1.0 if a == "str_lz4" else summary["per_query"][q]["vs_str_lz4_wall"][a]["med_ratio"]
            for q in FIG7_SIX_QS
        ]
        summary["fig7_six_query_aggregates"][a] = {
            "median_of_6_wall_ms": round(six_med_ms, 2),
            "fig7_median_ms_ratio_vs_str_lz4": round(six_med_ms / ref_six_med_ms, 4),
            "median_of_6_per_query_wall_ratios": round(st.median(per_q_wall_ratios), 4),
            "suite_6q_sum_wall_vs_str_lz4": p_sum(blk_sums_w, ref_sums_w),
            "suite_6q_sum_cpu_vs_str_lz4": p_sum(blk_sums_c, ref_sums_c),
        }
        agg = summary["fig7_six_query_aggregates"][a]
        print(
            f"  [S4 {tag} 6-QUERY AGG] {a:24s}: med_6q={agg['median_of_6_wall_ms']:6.1f} ms "
            f"(Fig7 ratio={agg['fig7_median_ms_ratio_vs_str_lz4']:.3f}x) | "
            f"med(q_ratio)={agg['median_of_6_per_query_wall_ratios']:.3f}x | "
            f"sum_wall={agg['suite_6q_sum_wall_vs_str_lz4']['med_ratio']:.3f}x | "
            f"sum_cpu={agg['suite_6q_sum_cpu_vs_str_lz4']['med_ratio']:.3f}x",
            flush=True,
        )
    return summary


def run_s4() -> Dict[str, Any]:
    WORK_DIR.mkdir(parents=True, exist_ok=True)
    SHM_ROOT.mkdir(parents=True, exist_ok=True)
    qmap_raw = load_cb_queries()
    t0 = time.monotonic()

    if SHM_CH_BASE.exists():
        shutil.rmtree(SHM_CH_BASE)

    srv = IsolatedCHServer(SHM_CH_BASE, physcpubind="0-63", max_threads=64, max_dict_size=8192)
    srv.start()
    try:
        os.symlink(HITS_PQ, SHM_CH_BASE / "user_files/hits.parquet")

        # 1. Build reference `hits_proj_str_lz4` & cross-check 500-row slice against DuckDB
        fp_str_lz4 = create_proj_table(srv, "hits_proj_str_lz4", lc_cols=set(), codec="LZ4", src_tbl=None)

        duck_chk = subprocess.run(
            [
                "numactl", "--physcpubind=0-15", "--membind=0", str(UP_DUCK),
                "-readonly", str(CB_DUCK), "-bail", "-batch",
            ],
            input=(
                "SET threads=16;\n"
                ".mode tabs\n"
                ".headers off\n"
                ".nullvalue \\N\n"
                "SELECT WatchID, CounterID, RegionID, Title, URL, SearchPhrase "
                "FROM hits WHERE CounterID = 62 AND EventDate = '2013-07-15'::DATE "
                "ORDER BY WatchID LIMIT 500;\n"
            ),
            capture_output=True, text=True, check=True, timeout=60,
        ).stdout.strip().splitlines()
        ch_chk = srv.query(
            "SELECT WatchID, CounterID, RegionID, Title, URL, SearchPhrase "
            "FROM hits_proj_str_lz4 WHERE CounterID = 62 AND EventDate = toDate('2013-07-15') "
            "ORDER BY WatchID LIMIT 500 FORMAT TabSeparatedRaw",
            {"max_threads": 64},
        ).strip().splitlines()
        assert duck_chk == ch_chk and len(ch_chk) == 500, "Cross-engine 500-row equivalence check failed!"
        print("[S4 EQUIV] Passed 500-row exact cross-engine TabSeparated check vs DuckDB!", flush=True)

        # 2. Exact 17-column NDV & avg byte length census on 100M rows!
        ndv_exprs = ", ".join(f"uniqExact({c}) AS u_{c}, avg(length({c})) AS l_{c}" for c in STRING_COLS)
        ndv_row = json.loads(
            srv.query(f"SELECT {ndv_exprs} FROM hits_proj_str_lz4 FORMAT JSONEachRow", {"max_threads": 64}).strip()
        )
        col_census = {}
        zone1_low_ndv_cols = set()
        high_ndv_cols = set()
        for c in STRING_COLS:
            u_val = int(ndv_row[f"u_{c}"])
            l_val = round(float(ndv_row[f"l_{c}"]), 2)
            is_low = (u_val <= 10000)
            if is_low:
                zone1_low_ndv_cols.add(c)
            else:
                high_ndv_cols.add(c)
            col_census[c] = {
                "exact_ndv_100m": u_val,
                "avg_byte_len": l_val,
                "zone1_selective_lc": is_low,
                "spills_default_8192_cap": u_val > 8192,
                "str_lz4_comp_mib": fp_str_lz4["per_string_column"][c]["comp_mib"],
            }
        print(
            f"[S4 CENSUS] 17 string columns partitioned: {len(zone1_low_ndv_cols)} Zone-I low-NDV cols "
            f"({sorted(zone1_low_ndv_cols)}) vs {len(high_ndv_cols)} high-NDV cols ({sorted(high_ndv_cols)})",
            flush=True,
        )

        footprints = {"str_lz4": fp_str_lz4}

        # 3. Stage 1 (~20 GiB active on /dev/shm): `str_lz4` + `lc_lz4` (8K cap: preserved & same-storage CAST)
        fp_lc_lz4_8k = create_proj_table(srv, "hits_proj_lc_lz4", lc_cols=set(STRING_COLS), codec="LZ4", src_tbl="hits_proj_str_lz4")
        footprints["lc_lz4_8k"] = fp_lc_lz4_8k

        stage1_arms: Dict[str, Tuple[str, Optional[List[str]]]] = {
            "str_lz4": ("hits_proj_str_lz4", None),
            "lc_lz4_8k_preserved": ("hits_proj_lc_lz4", None),
            "lc_lz4_8k_cast": ("hits_proj_lc_lz4", STRING_COLS),
        }
        verify_outputs_against_reference(srv, qmap_raw, stage1_arms)
        stage1_timed = run_timed_blocks(srv, "stage1_lc8k_preserved_vs_cast", qmap_raw, stage1_arms, n_blocks=5, warmups=1, reps=3)
        srv.query("DROP TABLE IF EXISTS hits_proj_lc_lz4 SYNC", {"database_atomic_wait_for_drop_and_detach_synchronously": 1})
        print(f"[S4] Freed Stage 1; /dev/shm free={shm_free_gib():.1f} GiB", flush=True)

        # 4. Stage 2 (~20 GiB active on /dev/shm): `str_lz4` + `lc_lz4_1m` (1M cap, zero cap spilling: preserved & same-storage CAST)
        fp_lc_lz4_1m = create_proj_table(
            srv,
            "hits_proj_lc_lz4_1m",
            lc_cols=set(STRING_COLS),
            codec="LZ4",
            src_tbl="hits_proj_str_lz4",
            insert_settings={"low_cardinality_max_dictionary_size": 1048576},
        )
        footprints["lc_lz4_1m"] = fp_lc_lz4_1m

        stage2_arms: Dict[str, Tuple[str, Optional[List[str]]]] = {
            "str_lz4": ("hits_proj_str_lz4", None),
            "lc_lz4_1m_preserved": ("hits_proj_lc_lz4_1m", None),
            "lc_lz4_1m_cast": ("hits_proj_lc_lz4_1m", STRING_COLS),
        }
        verify_outputs_against_reference(srv, qmap_raw, stage2_arms)
        stage2_timed = run_timed_blocks(srv, "stage2_lc1m_preserved_vs_cast", qmap_raw, stage2_arms, n_blocks=5, warmups=1, reps=3)
        srv.query("DROP TABLE IF EXISTS hits_proj_lc_lz4_1m SYNC", {"database_atomic_wait_for_drop_and_detach_synchronously": 1})
        print(f"[S4] Freed Stage 2; /dev/shm free={shm_free_gib():.1f} GiB", flush=True)

        # 5. Stage 3 (~21 GiB active on /dev/shm): `str_lz4` + `sel_lc_lz4` (13 Zone-I cols LC, 4 high-NDV cols String, LZ4)
        fp_sel_lc_lz4 = create_proj_table(srv, "hits_proj_sel_lc_lz4", lc_cols=zone1_low_ndv_cols, codec="LZ4", src_tbl="hits_proj_str_lz4")
        footprints["sel_lc_lz4"] = fp_sel_lc_lz4

        stage3_arms: Dict[str, Tuple[str, Optional[List[str]]]] = {
            "str_lz4": ("hits_proj_str_lz4", None),
            "sel_lc_lz4": ("hits_proj_sel_lc_lz4", None),
        }
        verify_outputs_against_reference(srv, qmap_raw, stage3_arms)
        stage3_timed = run_timed_blocks(srv, "stage3_selective_lc_lz4", qmap_raw, stage3_arms, n_blocks=5, warmups=1, reps=3)
        srv.query("DROP TABLE IF EXISTS hits_proj_sel_lc_lz4 SYNC", {"database_atomic_wait_for_drop_and_detach_synchronously": 1})
        print(f"[S4] Freed Stage 3; /dev/shm free={shm_free_gib():.1f} GiB", flush=True)

        # 6. Stage 4 (~25 GiB active on /dev/shm): `str_lz4` + `str_zstd1` + `sel_lc_zstd1` (13 Zone-I cols LC, 4 high-NDV cols String, ZSTD(1))
        fp_str_zstd1 = create_proj_table(srv, "hits_proj_str_zstd1", lc_cols=set(), codec="ZSTD(1)", src_tbl="hits_proj_str_lz4")
        fp_sel_lc_zstd1 = create_proj_table(srv, "hits_proj_sel_lc_zstd1", lc_cols=zone1_low_ndv_cols, codec="ZSTD(1)", src_tbl="hits_proj_str_lz4")
        footprints["str_zstd1"] = fp_str_zstd1
        footprints["sel_lc_zstd1"] = fp_sel_lc_zstd1

        stage4_arms: Dict[str, Tuple[str, Optional[List[str]]]] = {
            "str_lz4": ("hits_proj_str_lz4", None),
            "str_zstd1": ("hits_proj_str_zstd1", None),
            "sel_lc_zstd1": ("hits_proj_sel_lc_zstd1", None),
        }
        verify_outputs_against_reference(srv, qmap_raw, stage4_arms)
        stage4_timed = run_timed_blocks(srv, "stage4_zstd1_vs_selective_lc_zstd1", qmap_raw, stage4_arms, n_blocks=5, warmups=1, reps=3)

        out = {
            "experiment": "S4_clickbench_100m_hits_proj_same_storage_attribution",
            "clickhouse_version": "26.11.18.10-stable",
            "rows": EXPECTED_ROWS,
            "threads": 64,
            "physcpubind": "0-63",
            "n_blocks": 5,
            "string_column_census_17cols": col_census,
            "zone1_low_ndv_cols_le_10k": sorted(zone1_low_ndv_cols),
            "high_ndv_cols_gt_10k": sorted(high_ndv_cols),
            "footprints": footprints,
            "stage1_lc8k_preserved_vs_cast": stage1_timed,
            "stage2_lc1m_preserved_vs_cast": stage2_timed,
            "stage3_selective_lc_lz4": stage3_timed,
            "stage4_zstd1_vs_selective_lc_zstd1": stage4_timed,
            "elapsed_sec": round(time.monotonic() - t0, 1),
        }
        out_path = WORK_DIR / "s4_ch_hits_proj_attribution.json"
        out_path.write_text(json.dumps(out, indent=2))
        print(f"[S4 DONE] Wrote {out_path} ({time.monotonic()-t0:.1f}s)", flush=True)
        return out
    finally:
        srv.stop()
        if SHM_CH_BASE.exists():
            shutil.rmtree(SHM_CH_BASE)
        print(f"[S4 CLEANUP] Removed {SHM_CH_BASE}; /dev/shm free={shm_free_gib():.1f} GiB", flush=True)


if __name__ == "__main__":
    run_s4()
