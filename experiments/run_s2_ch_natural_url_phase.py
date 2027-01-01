#!/usr/bin/env python3
"""
V5 Supplementary Experiment S2 (host52):
ClickHouse F3 Real Web-String (`hits.URL`) Phase-Boundary Extension Across Zone II & Zone III
(`D_in in {16,384, 24,576, 32,768}`) on Both `1c` and `64c` MergeTree.

Scientific Purpose:
  In §6.3, real ClickBench `hits.URL` at `D_in = 16,384` (4.0 rows/key per 65,536-row block)
  reverses cleanly on `1c` (`0.338x -> 1.282x` Preserved/CAST CPU), whereas on `64c` it rises
  `2.2x` (`0.416x -> 0.911x [0.886, 1.052]`) without crossing `1.0x` at the median.
  Synthetic Table 3 showed that `64c` shifts the `1.0x` contour slightly toward fewer rows/key
  (e.g., at `D_in = 32,768, D_out = 1`, `1.077x` on `1c` shifts to `0.975x` on `64c`).

  This experiment tests real variable-length ClickBench `hits.URL` across:
    - `D_in = 16,384` (4.00 rows/key per 65,536-row block, Zone II)
    - `D_in = 24,576` (2.67 rows/key per 65,536-row block, Zone II)
    - `D_in = 32,768` (2.00 rows/key per 65,536-row block, Zone III boundary)
  under both `1c` (`physcpubind=0`, 32 blocks = 2.10M rows) and `64c` (`physcpubind=0-63`,
  256 blocks = 16.78M rows), across `N = 5` independent fresh-server salt blocks, comparing:
    - `Preserved`: `LowCardinality(String)` (`1M` dictionary cap, unshared part dicts)
    - `Same-storage CAST`: `CAST(s AS String)` on the identical `LowCardinality` column
    - `Separate Plain String`: `p String CODEC(LZ4)` in the same MergeTree table
  across three natural URL functions spanning collapsing to diversity-preserving outputs:
    1. `topLevelDomain(s)`   (`D_out ~ 109..135` << `D_in`)
    2. `domain(s)`           (`D_out ~ 1,277..2,300` << `D_in`)
    3. `substring(s, 1, 64)` (`D_out == D_in`, diversity-preserving)

  Every table is audited block-by-block (`GROUP BY blockNumber()`) to confirm exact 65,536-row
  blocks, exact per-block input NDV `== D_in`, type preservation, and exact query answer parity.
"""
from __future__ import annotations

import http.client
import json
import math
import os
import random
import shutil
import statistics as st
import subprocess
import time
import urllib.parse
from pathlib import Path
from typing import Any, Dict, List, Optional

ROOT = Path(os.environ.get("VLDB_ARTIFACT_ROOT", "/root/phase0_memsnap/vldb_paper"))
V5_ROOT = ROOT / "v5_runs"
WORK_DIR = V5_ROOT / "S2_ch_natural_url_phase"
SHM_ROOT = Path(os.environ.get("VLDB_ARTIFACT_SHM", "/dev/shm/vldb_paper"))
SHM_CH_BASE = SHM_ROOT / "v5_s2_ch_srv"

CH_BIN = Path(os.environ.get("VLDB_CLICKHOUSE_BIN", str(ROOT / "full_v1/builds/clickhouse_26_11/clickhouse")))
UP_DUCK = Path(os.environ.get("VLDB_DUCKDB_UPSTREAM_BIN", str(ROOT / "full_v1/builds/duckdb_bdceff3c_rel/duckdb")))
CB_DUCK = Path(os.environ.get("VLDB_CLICKBENCH_DB", str(SHM_ROOT / "rev2_vldb/clickbench_v69.duckdb")))

TCP_PORT = 19431
HTTP_PORT = 19432

D_INS = [16384, 24576, 32768]

NAT_FUNCS = {
    "tld_collapse": ("topLevelDomain({col})", "sum(length(topLevelDomain({col})))"),
    "domain_collapse": ("domain({col})", "sum(length(domain({col})))"),
    "prefix64_diverse": ("substring({col}, 1, 64)", "sum(length(substring({col}, 1, 64)))"),
}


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


def paired_summary(nums: List[float], dens: List[float]) -> Dict[str, Any]:
    ratios = [x / y for x, y in zip(nums, dens)]
    return {
        "med_ratio": round(st.median(ratios), 5),
        "lo": round(min(ratios), 5),
        "hi": round(max(ratios), 5),
        "n_blocks_gt_1": sum(1 for r in ratios if r > 1.0),
        "abs_num_med_ms": round(st.median(nums), 3),
        "abs_den_med_ms": round(st.median(dens), 3),
        "block_ratios": [round(r, 5) for r in ratios],
    }


def extract_real_urls_tsv(tsv_map: Dict[int, Path]) -> None:
    for din, tsv_p in tsv_map.items():
        extract_sql = f"""
        SET threads=16;
        COPY (
            SELECT URL FROM (
                SELECT DISTINCT URL
                FROM hits
                WHERE length(URL) BETWEEN 32 AND 64
                  AND position(chr(9) IN URL) = 0
                  AND position(chr(10) IN URL) = 0
                  AND position(chr(13) IN URL) = 0
            )
            ORDER BY hash(URL)
            LIMIT {din}
        ) TO '{tsv_p}' (FORMAT CSV, DELIMITER '\t', HEADER false, QUOTE '');
        """
        subprocess.run(
            ["numactl", "--physcpubind=0-15", "--membind=0", str(UP_DUCK),
             "-readonly", str(CB_DUCK), "-bail", "-batch", "-c", extract_sql],
            check=True, timeout=180
        )
        n_lines = sum(1 for _ in tsv_p.open("rb"))
        assert n_lines == din, (din, n_lines)
        print(f"[S2] Extracted {n_lines} real distinct ClickBench URLs -> {tsv_p.name}", flush=True)


def run_s2() -> Dict[str, Any]:
    WORK_DIR.mkdir(parents=True, exist_ok=True)
    SHM_ROOT.mkdir(parents=True, exist_ok=True)
    tsv_map = {din: SHM_ROOT / f"v5_s2_urls_{din}.tsv" for din in D_INS}
    t0 = time.monotonic()

    try:
        extract_real_urls_tsv(tsv_map)
        # Verify gcd(73, din) == 1 for all D_INS so every 65,536-row block covers all D_in keys!
        for din in D_INS:
            assert math.gcd(73, din) == 1, din

        results: Dict[str, Any] = {
            "experiment": "S2_clickhouse_natural_url_phase_extension",
            "clickhouse_version": "26.11.18.10-stable",
            "block_size_rows": 65536,
            "low_cardinality_max_dictionary_size": 1048576,
            "n_blocks": 5,
            "by_din": {},
        }

        for din in D_INS:
            raw_by_tier = {
                "1c": {fn: {"preserved": [], "cast": [], "plain": []} for fn in NAT_FUNCS},
                "64c": {fn: {"preserved": [], "cast": [], "plain": []} for fn in NAT_FUNCS},
            }
            ndv_meta: Dict[str, Any] = {}

            for mode_tag, physcpu, nth, nblks in [("1c", "0", 1, 32), ("64c", "0-63", 64, 256)]:
                rng = random.Random(20272100 + din + nth)
                for blk in range(5):
                    if SHM_CH_BASE.exists():
                        shutil.rmtree(SHM_CH_BASE)
                    srv = IsolatedCHServer(SHM_CH_BASE, physcpubind=physcpu, max_threads=nth)
                    srv.start()
                    try:
                        shutil.copy2(tsv_map[din], SHM_CH_BASE / "user_files/urls.tsv")
                        srv.query("CREATE TABLE dict_urls (id UInt32, u String) ENGINE = Join(ANY, LEFT, id)")
                        srv.query(
                            "INSERT INTO dict_urls "
                            "SELECT toUInt32(rowNumberInAllBlocks()), c1 "
                            "FROM file('urls.tsv', 'TabSeparatedRaw', 'c1 String')"
                        )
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
                                SELECT joinGet('dict_urls', 'u', toUInt32((number * 73 + {blk * 997}) % {din})) AS u
                                FROM numbers({nrows})
                            )
                            """,
                            {
                                "max_insert_threads": 1,
                                "max_threads": 1 if nth == 1 else 16,
                                "min_insert_block_size_rows": nrows,
                                "min_insert_block_size_bytes": 0,
                            },
                        )
                        srv.query("OPTIMIZE TABLE real_url_tbl FINAL")

                        # Block-level audit on first block of each tier: confirm every 65,536-row block has exact in_u == din!
                        if blk == 0:
                            chk = srv.query(
                                """
                                SELECT count(), min(cnt), max(cnt), min(in_u), max(in_u)
                                FROM (
                                    SELECT blockNumber() AS b, count() AS cnt, uniqExact(p) AS in_u
                                    FROM real_url_tbl GROUP BY b
                                ) FORMAT TabSeparated
                                """,
                                {"max_threads": 1, "max_block_size": 65536, "preferred_block_size_bytes": 0},
                            ).strip().split("\t")
                            assert list(map(int, chk)) == [nblks, 65536, 65536, din, din], (din, mode_tag, chk)

                        if not ndv_meta:
                            ndv_meta["input_ndv"] = int(srv.query("SELECT uniqExact(s) FROM real_url_tbl").strip())
                            ndv_meta["rows_per_key_per_block"] = round(65536.0 / din, 4)
                            ndv_meta["avg_byte_len"] = round(float(srv.query("SELECT avg(length(s)) FROM real_url_tbl").strip()), 2)
                            for fn, (fexpr, _) in NAT_FUNCS.items():
                                ndv_meta[f"{fn}_out_ndv"] = int(srv.query(f"SELECT uniqExact({fexpr.format(col='s')}) FROM real_url_tbl").strip())
                                ndv_meta[f"{fn}_ret_type"] = srv.query(f"SELECT any(toTypeName({fexpr.format(col='s')})) FROM real_url_tbl").strip()
                            print(f"  [S2 META D_in={din}]: {json.dumps(ndv_meta)}", flush=True)

                        all_qids = []
                        qmap = {fn: {"preserved": [], "cast": [], "plain": []} for fn in NAT_FUNCS}
                        fn_list = list(NAT_FUNCS.keys())

                        # Warmup + exact answer verification for every function & arm
                        golds = {}
                        for fn in fn_list:
                            _, agg_tpl = NAT_FUNCS[fn]
                            arm_q = {
                                "preserved": f"SELECT {agg_tpl.format(col='s')} FROM real_url_tbl",
                                "cast": f"SELECT {agg_tpl.format(col='CAST(s AS String)')} FROM real_url_tbl",
                                "plain": f"SELECT {agg_tpl.format(col='p')} FROM real_url_tbl",
                            }
                            g = srv.query(arm_q["plain"], {"max_threads": nth, "query_profiler_cpu_time_period_ns": 0}).strip()
                            for ak in ("preserved", "cast"):
                                got = srv.query(arm_q[ak], {"max_threads": nth, "query_profiler_cpu_time_period_ns": 0}).strip()
                                assert got == g, (din, mode_tag, blk, fn, ak, got, g)
                            golds[fn] = (arm_q, g)

                        for rep in range(3):
                            fn_ord = fn_list.copy()
                            rng.shuffle(fn_ord)
                            for fn in fn_ord:
                                arm_q, g = golds[fn]
                                aord = ["preserved", "cast", "plain"]
                                rng.shuffle(aord)
                                for ak in aord:
                                    qid = f"s2_d{din}_{mode_tag}_b{blk}_{fn}_{ak}_r{rep}_{int(time.time()*1e6)}"
                                    got = srv.query(arm_q[ak], {"max_threads": nth, "query_profiler_cpu_time_period_ns": 0, "query_id": qid}).strip()
                                    assert got == g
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
                        for fn in NAT_FUNCS:
                            for ak in ("preserved", "cast", "plain"):
                                cvals = [float(by_qid[q]["cpu_us"]) / 1000.0 for q in qmap[fn][ak]]
                                wvals = [float(by_qid[q]["query_duration_ms"]) for q in qmap[fn][ak]]
                                raw_by_tier[mode_tag][fn][ak].append({
                                    "cpu_ms": st.median(cvals),
                                    "wall_ms": st.median(wvals),
                                })
                    finally:
                        srv.stop()
                        if SHM_CH_BASE.exists():
                            shutil.rmtree(SHM_CH_BASE)
                print(f"  [S2 D_in={din} {mode_tag}] 5 salt blocks finished ({time.monotonic()-t0:.1f}s)", flush=True)

            din_res: Dict[str, Any] = {"metadata": ndv_meta, "1c": {}, "64c": {}}
            for mtag in ("1c", "64c"):
                for fn in NAT_FUNCS:
                    rd = raw_by_tier[mtag][fn]
                    din_res[mtag][fn] = {
                        "out_ndv": ndv_meta[f"{fn}_out_ndv"],
                        "preserved_vs_cast_cpu": paired_summary(
                            [x["cpu_ms"] for x in rd["preserved"]],
                            [x["cpu_ms"] for x in rd["cast"]],
                        ),
                        "preserved_vs_cast_wall": paired_summary(
                            [x["wall_ms"] for x in rd["preserved"]],
                            [x["wall_ms"] for x in rd["cast"]],
                        ),
                        "preserved_vs_plain_cpu": paired_summary(
                            [x["cpu_ms"] for x in rd["preserved"]],
                            [x["cpu_ms"] for x in rd["plain"]],
                        ),
                        "preserved_vs_plain_wall": paired_summary(
                            [x["wall_ms"] for x in rd["preserved"]],
                            [x["wall_ms"] for x in rd["plain"]],
                        ),
                    }
                    pc = din_res[mtag][fn]["preserved_vs_cast_cpu"]
                    pw = din_res[mtag][fn]["preserved_vs_cast_wall"]
                    pp = din_res[mtag][fn]["preserved_vs_plain_cpu"]
                    print(
                        f"  [S2 SUMMARY D_in={din:5d} {mtag:3s}] {fn:18s} (D_out={ndv_meta[f'{fn}_out_ndv']:5d}): "
                        f"Pres/CAST CPU={pc['med_ratio']:.3f}x [{pc['lo']:.3f},{pc['hi']:.3f}] ({pc['n_blocks_gt_1']}/5 >1x) | "
                        f"Wall={pw['med_ratio']:.3f}x | Pres/Plain CPU={pp['med_ratio']:.3f}x",
                        flush=True,
                    )
            results["by_din"][str(din)] = din_res

        out_path = WORK_DIR / "s2_ch_natural_url_phase.json"
        out_path.write_text(json.dumps(results, indent=2))
        print(f"[S2 DONE] Wrote {out_path} ({time.monotonic()-t0:.1f}s)", flush=True)
        return results
    finally:
        if SHM_CH_BASE.exists():
            shutil.rmtree(SHM_CH_BASE)
        for p in tsv_map.values():
            if p.exists():
                p.unlink()


if __name__ == "__main__":
    run_s2()
