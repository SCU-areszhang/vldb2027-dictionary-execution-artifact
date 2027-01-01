#!/usr/bin/env python3
"""P0-3: ClickHouse Single-Factor Controlled Study (NDV, Length, Block Size, Skew),
Clean Same-Path 45M o_clerk Rebuild, and Native IFunction.cpp trace_log Profiling.
Uses unmodified official ClickHouse v26.11.18.10 on Node-0 tmpfs (64c_1sock).
"""
import itertools
import json
import math
import os
import random
import shutil
import signal
import statistics
import subprocess
import sys
import time
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

sys.path.insert(0, '/root/phase0_memsnap/vldb_paper/full_v1/scripts')
import common_affinity as ca

REV2 = Path('/root/phase0_memsnap/vldb_paper/rev2_vldb')
CH_BIN = '/root/phase0_memsnap/vldb_paper/full_v1/builds/clickhouse_26_11/usr/bin/clickhouse'
DUCK_BIN = str(REV2 / 'builds/duckdb_rev2_rel/duckdb')
TPCH_DB = '/dev/shm/vldb_paper/full_v1/tpch_sf30_v69.duckdb'

CH_ROOT = Path('/dev/shm/vldb_paper/rev2_vldb/ch_rev2')
LOG_DIR = REV2 / 'logs/p0_3'
REP_DIR = REV2 / 'reports'
LOG_DIR.mkdir(parents=True, exist_ok=True)
REP_DIR.mkdir(parents=True, exist_ok=True)

PORT = 19211
N_ROWS = 45_000_000

def get_numactl_prefix(topo, aff_mode: str = '64c_1sock') -> List[str]:
    ret = ca.build_numactl_cmd(aff_mode, topo)
    return ret[0] if isinstance(ret, tuple) else ret

def write_ch_configs(base: Path, max_dict_size: int, single_dict: int, max_threads: int = 64) -> Tuple[Path, Path]:
    for sub in ['data', 'tmp', 'user_files', 'format_schemas', 'log']:
        (base / sub).mkdir(parents=True, exist_ok=True)
    cfg = base / 'config.xml'
    usr = base / 'users.xml'
    cfg.write_text(f'''<clickhouse>
    <logger>
        <level>warning</level>
        <log>{base}/log/server.log</log>
        <errorlog>{base}/log/err.log</errorlog>
    </logger>
    <tcp_port>{PORT}</tcp_port>
    <listen_host>127.0.0.1</listen_host>
    <path>{base}/data/</path>
    <tmp_path>{base}/tmp/</tmp_path>
    <user_files_path>{base}/user_files/</user_files_path>
    <format_schema_path>{base}/format_schemas/</format_schema_path>
    <users_config>{usr}</users_config>
    <mark_cache_size>5368709120</mark_cache_size>
    <uncompressed_cache_size>0</uncompressed_cache_size>
    <query_log>
        <database>system</database>
        <table>query_log</table>
        <flush_interval_milliseconds>500</flush_interval_milliseconds>
    </query_log>
    <trace_log>
        <database>system</database>
        <table>trace_log</table>
        <flush_interval_milliseconds>500</flush_interval_milliseconds>
    </trace_log>
</clickhouse>
''')
    usr.write_text(f'''<clickhouse>
    <profiles>
        <default>
            <max_threads>{max_threads}</max_threads>
            <low_cardinality_max_dictionary_size>{max_dict_size}</low_cardinality_max_dictionary_size>
            <low_cardinality_use_single_dictionary_for_part>{single_dict}</low_cardinality_use_single_dictionary_for_part>
            <allow_introspection_functions>1</allow_introspection_functions>
            <log_queries>1</log_queries>
            <query_profiler_cpu_time_period_ns>0</query_profiler_cpu_time_period_ns>
            <query_profiler_real_time_period_ns>0</query_profiler_real_time_period_ns>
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
    <quotas>
        <default>
            <interval>
                <duration>3600</duration><queries>0</queries><errors>0</errors>
                <result_rows>0</result_rows><read_rows>0</read_rows><execution_time>0</execution_time>
            </interval>
        </default>
    </quotas>
</clickhouse>
''')
    return cfg, usr

class CHServer:
    def __init__(self, topo, base: Path, max_dict_size: int = 1048576, single_dict: int = 0, max_threads: int = 64):
        self.topo = topo
        self.base = base
        self.max_dict_size = max_dict_size
        self.single_dict = single_dict
        self.max_threads = max_threads
        self.proc: Optional[subprocess.Popen] = None

    def start(self) -> int:
        cfg, _ = write_ch_configs(self.base, self.max_dict_size, self.single_dict, self.max_threads)
        cmd = get_numactl_prefix(self.topo, '64c_1sock') + [CH_BIN, 'server', f'--config-file={cfg}']
        self.proc = subprocess.Popen(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        for _ in range(100):
            if self.proc.poll() is not None:
                err = (self.base / 'log/err.log').read_text(errors='ignore')[-500:] if (self.base / 'log/err.log').exists() else ''
                raise RuntimeError(f'CH server died early rc={self.proc.returncode}: {err}')
            p = subprocess.run([CH_BIN, 'client', '--port', str(PORT), '--query', 'SELECT 1'],
                               capture_output=True, text=True)
            if p.returncode == 0:
                return self.proc.pid
            time.sleep(0.2)
        raise RuntimeError('CH server failed to start')

    def stop(self) -> None:
        if self.proc is not None and self.proc.poll() is None:
            self.proc.terminate()
            try:
                self.proc.wait(timeout=15)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait(timeout=5)
        self.proc = None

    def vmhwm_mib(self) -> float:
        if self.proc is None:
            return 0.0
        st = Path(f'/proc/{self.proc.pid}/status').read_text()
        for ln in st.splitlines():
            if ln.startswith('VmHWM:'):
                return int(ln.split()[1]) / 1024.0
        return 0.0

    def query(self, sql: str, settings: Optional[Dict[str, Any]] = None) -> str:
        cmd = [CH_BIN, 'client', '--port', str(PORT)]
        if settings:
            for k, v in settings.items():
                cmd.append(f'--{k}={v}')
        cmd.extend(['--query', sql])
        p = subprocess.run(cmd, capture_output=True, text=True)
        if p.returncode != 0:
            raise RuntimeError(f'CH query failed ({sql[:120]}): {p.stderr[:500]}')
        return p.stdout

def run_timed_ch_query(srv: CHServer, sql: str, tag: str, warmups: int = 2, reps: int = 5,
                       extra_settings: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
    base_set = {'max_threads': 64, 'query_profiler_cpu_time_period_ns': 0, 'query_profiler_real_time_period_ns': 0}
    if extra_settings:
        base_set.update(extra_settings)
    out_ref = None
    for w in range(warmups):
        s = dict(base_set, log_comment=f'{tag}__w{w}')
        o = srv.query(sql, s).strip()
        if out_ref is None:
            out_ref = o
    qids = []
    wall_cli = []
    for r in range(reps):
        qid = f'{tag}__r{r}__{int(time.time()*1e6)}'
        s = dict(base_set, query_id=qid, log_comment=f'{tag}__r{r}')
        t0 = time.perf_counter()
        o = srv.query(sql, s).strip()
        t1 = time.perf_counter()
        assert o == out_ref, f'Self-consistency mismatch for {tag}: {o} != {out_ref}'
        qids.append(qid)
        wall_cli.append((t1 - t0) * 1000.0)
    srv.query('SYSTEM FLUSH LOGS')
    qid_list = ','.join(f"'{q}'" for q in qids)
    meta_sql = f'''
    SELECT
        query_id,
        query_duration_ms,
        memory_usage,
        read_rows,
        read_bytes,
        ProfileEvents['UserTimeMicroseconds'] + ProfileEvents['SystemTimeMicroseconds'] AS cpu_us,
        ProfileEvents['ReadCompressedBytes'] AS read_comp_bytes,
        ProfileEvents['SelectedMarks'] AS sel_marks
    FROM system.query_log
    WHERE type = 'QueryFinish' AND query_id IN ({qid_list})
    FORMAT JSONEachRow
    '''
    rows = [json.loads(ln) for ln in srv.query(meta_sql).splitlines() if ln.strip()]
    assert len(rows) == reps, f'Expected {reps} query_log rows for {tag}, got {len(rows)}'
    ws = [float(r['query_duration_ms']) for r in rows]
    cs = [float(r['cpu_us']) / 1000.0 for r in rows]
    ms = [float(r['memory_usage']) / (1024.0 * 1024.0) for r in rows]
    rcb = [float(r['read_comp_bytes']) / (1024.0 * 1024.0) for r in rows]
    rb = [float(r['read_bytes']) / (1024.0 * 1024.0) for r in rows]
    return {
        'result_str': out_ref,
        'wall_med_ms': statistics.median(ws),
        'wall_cli_med_ms': statistics.median(wall_cli),
        'cpu_med_ms': statistics.median(cs),
        'mem_med_mib': statistics.median(ms),
        'read_comp_med_mib': statistics.median(rcb),
        'read_bytes_med_mib': statistics.median(rb),
        'marks': int(rows[0]['sel_marks']),
        'wall_reps_ms': ws,
        'cpu_reps_ms': cs,
        'mem_reps_mib': ms,
    }

def paired_bootstrap_ci(num_vals: List[float], den_vals: List[float], seed: int = 2027) -> Dict[str, Any]:
    n = len(num_vals)
    ratios = [a / b if b > 0 else 1.0 for a, b in zip(num_vals, den_vals)]
    med = statistics.median(ratios)
    if n <= 5:
        boots = sorted(statistics.median(c) for c in itertools.product(ratios, repeat=n))
    else:
        rng = random.Random(seed)
        boots = sorted(statistics.median([ratios[rng.randrange(n)] for _ in range(n)]) for _ in range(10000))
    return {
        'n': n,
        'med_ratio': med,
        'ci95_lo': boots[int(0.025 * len(boots))],
        'ci95_hi': boots[int(0.975 * len(boots))],
        'num_med': statistics.median(num_vals),
        'den_med': statistics.median(den_vals),
        'ratios': ratios,
    }

def classify_stack(frames: List[str]) -> str:
    joined = ' || '.join(frames)
    if any(k in joined for k in ['ReverseIndex', 'uniqueInsertRange', 'ColumnUnique', 'insertRangeFromDictionaryEncodedColumn']):
        return 'output_dict_rebuild'
    if any(k in joined for k in ['executeWithoutLowCardinalityColumns', 'convertToFullColumn', 'ColumnLowCardinality::index']):
        return 'fallback_full_expand'
    if any(k in joined for k in ['getMinimalDictionaryEncodedColumn', 'selectIndexImpl', 'ColumnLowCardinality::Dictionary::compact', 'compactIfSharedDictionary']):
        return 'dict_minimal_or_remap'
    if any(k in joined for k in ['Aggregator', 'AggregateFunction', 'HashMethod']):
        return 'aggregation_hash'
    if any(k in joined for k in ['LZ4', 'ZSTD', 'CompressedReadBuffer', 'MergeTreeReader', 'SerializationLowCardinality', 'SerializationString', 'deserializeBinary']):
        return 'storage_scan_decode'
    if any(k in joined for k in ['Substring', 'Length', 'MatchImpl', 'PositionImpl', 'Volnitsky', 'FunctionString', 'GatherUtils', 'StringSearcher', 'executeImpl']):
        return 'string_expr_kernel'
    return 'other_framework'

def profile_query_stacks(srv: CHServer, sql: str, tag: str, extra_settings: Optional[Dict[str, Any]] = None, min_repeats: int = 12) -> Dict[str, Any]:
    base_set = {'max_threads': 64, 'query_profiler_cpu_time_period_ns': 1000000, 'query_profiler_real_time_period_ns': 0}
    if extra_settings:
        base_set.update(extra_settings)
    # Warmup once without profiler
    srv.query(sql, dict(base_set, query_profiler_cpu_time_period_ns=0))
    qids = []
    for r in range(min_repeats):
        qid = f'prof_{tag}_r{r}_{int(time.time()*1e6)}'
        srv.query(sql, dict(base_set, query_id=qid))
        qids.append(qid)
    srv.query('SYSTEM FLUSH LOGS')
    qid_list = ','.join(f"'{q}'" for q in qids)
    # Fetch demangled top-12 frames per distinct stack
    trace_sql = f'''
    SELECT
        count() AS samples,
        arraySlice(arrayMap(x -> demangle(addressToSymbol(x)), trace), 1, 14) AS frames
    FROM system.trace_log
    WHERE trace_type = 'CPU' AND query_id IN ({qid_list})
    GROUP BY frames
    FORMAT JSONEachRow
    '''
    buckets: Dict[str, int] = {
        'output_dict_rebuild': 0,
        'fallback_full_expand': 0,
        'dict_minimal_or_remap': 0,
        'string_expr_kernel': 0,
        'storage_scan_decode': 0,
        'aggregation_hash': 0,
        'other_framework': 0,
    }
    top_stacks = []
    total_samples = 0
    for ln in srv.query(trace_sql).splitlines():
        if not ln.strip():
            continue
        row = json.loads(ln)
        cnt = int(row['samples'])
        fr = row['frames']
        cat = classify_stack(fr)
        buckets[cat] += cnt
        total_samples += cnt
        top_stacks.append((cnt, cat, ' <- '.join(fr[:4])))
    top_stacks.sort(reverse=True)
    pct = {k: (100.0 * v / total_samples if total_samples > 0 else 0.0) for k, v in buckets.items()}
    return {
        'total_samples': total_samples,
        'counts': buckets,
        'pct': pct,
        'top_10_stacks': [{'samples': c, 'cat': cat, 'stack': st} for c, cat, st in top_stacks[:10]],
    }

def table_storage_stats(srv: CHServer, table: str) -> Dict[str, Any]:
    sql = f'''
    SELECT
        name, type, parts, marks, rows,
        data_compressed_bytes, data_uncompressed_bytes
    FROM (
        SELECT
            column AS name, any(type) AS type, count() AS parts, sum(marks) AS marks, sum(rows) AS rows,
            sum(column_data_compressed_bytes) AS data_compressed_bytes,
            sum(column_data_uncompressed_bytes) AS data_uncompressed_bytes
        FROM system.parts_columns
        WHERE active AND table = '{table}'
        GROUP BY column
    )
    FORMAT JSONEachRow
    '''
    rows = [json.loads(ln) for ln in srv.query(sql).splitlines() if ln.strip()]
    # Also sum actual physical .bin / .dict.bin / .size.bin on disk in data/default/<table>
    tdir = CH_ROOT / 'data/data/default' / table
    stream_bytes: Dict[str, int] = {}
    if tdir.exists():
        for p in tdir.rglob('*'):
            if p.is_file() and (p.name.endswith('.bin') or p.name.endswith('.cmrk2') or p.name.endswith('.cmrk3') or p.name.endswith('.mrk2')):
                stream_bytes[p.name] = stream_bytes.get(p.name, 0) + p.stat().st_size
    return {'parts_columns': rows, 'stream_bytes': stream_bytes, 'total_bin_mib': sum(v for k, v in stream_bytes.items() if k.endswith('.bin')) / (1024*1024)}

def build_expr_sql(tbl: str, col_expr: str, op: str, sample_val: str) -> str:
    if op == 'Op1_Expr':
        return f'SELECT count(), sum(length({col_expr})), sum(length(substring({col_expr}, 2, 4))), sum(length(substring({col_expr}, 4, 4))) FROM {tbl}'
    if op == 'Op2_GroupBy':
        return f'SELECT count(), sum(c) FROM (SELECT {col_expr} AS k, count() AS c FROM {tbl} GROUP BY k)'
    if op == 'Op3_FilterEq':
        return f"SELECT count() FROM {tbl} WHERE {col_expr} = '{sample_val}'"
    if op == 'Op4_Like':
        return f"SELECT count() FROM {tbl} WHERE {col_expr} LIKE '%A7F%'"
    if op == 'Bare_Count':
        return f'SELECT count() FROM {tbl}'
    if op == 'Bare_Len':
        return f'SELECT count(), sum(length({col_expr})) FROM {tbl}'
    if op == 'Bare_Sub1':
        return f'SELECT count(), sum(length(substring({col_expr}, 3, 8))) FROM {tbl}'
    raise ValueError(op)

def main():
    t0 = time.time()
    topo = ca.discover_topology()
    if CH_ROOT.exists():
        shutil.rmtree(CH_ROOT)
    CH_ROOT.mkdir(parents=True, exist_ok=True)

    # Export TPC-H SF30 o_clerk once to /dev/shm parquet for clean identical-path 45M rebuild
    (CH_ROOT / 'user_files').mkdir(parents=True, exist_ok=True)
    oclerk_pq = CH_ROOT / 'user_files' / 'oclerk_45m.parquet'
    print('=== Step 0: Export clean 45M orders.o_clerk Parquet from frozen tpch_sf30_v69.duckdb ===', flush=True)
    subprocess.run(
        get_numactl_prefix(topo) + [DUCK_BIN, '-readonly', TPCH_DB, '-c',
         f"SET threads=64; COPY (SELECT o_clerk FROM orders) TO '{oclerk_pq}' (FORMAT PARQUET, COMPRESSION ZSTD);"],
        check=True
    )
    print(f'Exported {oclerk_pq} ({oclerk_pq.stat().st_size/1e6:.1f} MB) in {time.time()-t0:.1f}s', flush=True)

    # === Step 1: Build ALL Single-Factor Tables & Clean 45M o_clerk Tables ===
    print('=== Step 1: Materialize Single-Factor Tables (d1048576_s0) ===', flush=True)
    ndv_list = [1000, 3000, 10000, 30000, 100000, 250000, 500000]
    len_list = [8, 24, 64, 128]
    storage_meta: Dict[str, Any] = {}

    srv = CHServer(topo, CH_ROOT, max_dict_size=1048576, single_dict=0, max_threads=64)
    srv.start()
    try:
        def create_synth_pair(prefix: str, expr_sql: str):
            for kind, col_type in [('str', 'String'), ('lc', 'LowCardinality(String)')]:
                tname = f'{prefix}_{kind}'
                srv.query(f'DROP TABLE IF EXISTS {tname}')
                srv.query(f'''
                    CREATE TABLE {tname} (s {col_type} CODEC(LZ4))
                    ENGINE = MergeTree ORDER BY tuple()
                    SETTINGS index_granularity = 8192, index_granularity_bytes = 0, min_bytes_for_wide_part = 0
                ''')
                srv.query(f'INSERT INTO {tname} SELECT {expr_sql} FROM numbers({N_ROWS})',
                          {'max_insert_threads': 64, 'max_threads': 64})
                srv.query(f'OPTIMIZE TABLE {tname} FINAL')
                storage_meta[tname] = table_storage_stats(srv, tname)
            print(f'  Built {prefix}_str ({storage_meta[prefix+"_str"]["total_bin_mib"]:.1f} MiB) & {prefix}_lc ({storage_meta[prefix+"_lc"]["total_bin_mib"]:.1f} MiB) [{time.time()-t0:.1f}s]', flush=True)

        def payload_expr(did_expr: str, L: int) -> str:
            # Realistic exact-length L-byte alphanumeric payload (no artificial zero-padding LZ4 collapse)
            if L <= 32:
                return f"substring(hex(sipHash128({did_expr}, 1::UInt64)), 1, {L})"
            if L <= 64:
                return f"substring(concat(hex(sipHash128({did_expr}, 1::UInt64)), hex(sipHash128({did_expr}, 2::UInt64))), 1, {L})"
            return f"substring(concat(hex(sipHash128({did_expr}, 1::UInt64)), hex(sipHash128({did_expr}, 2::UInt64)), hex(sipHash128({did_expr}, 3::UInt64)), hex(sipHash128({did_expr}, 4::UInt64))), 1, {L})"

        # 1A: Pure NDV sweep at fixed L=24B, uniform hash
        for ndv in ndv_list:
            create_synth_pair(f'ndv_{ndv}_L24', payload_expr(f'(cityHash64(number) % {ndv})', 24))

        # 1B: Pure Length sweep at fixed NDV=30K & NDV=250K (L=8, 64, 128; L=24 already built!)
        for ndv in [30000, 250000]:
            for L in [8, 64, 128]:
                create_synth_pair(f'ndv_{ndv}_L{L}', payload_expr(f'(cityHash64(number) % {ndv})', L))

        # 1C: Skewed (90% hot 1K keys + 10% tail 249K keys = 250K NDV, L=24B)
        skew_did = 'if((cityHash64(number, 7) % 10) < 9, cityHash64(number) % 1000, 1000 + (cityHash64(number) % 249000))'
        create_synth_pair('ndv_250000_L24_skew', payload_expr(skew_did, 24))

        # 1D: Clean same-path 45M o_clerk String_LZ4 + d65536_s0 (under cap=65536 restart next)
        srv.query('DROP TABLE IF EXISTS oclerk_str')
        srv.query('''CREATE TABLE oclerk_str (s String CODEC(LZ4)) ENGINE = MergeTree ORDER BY tuple()
                     SETTINGS index_granularity = 8192, index_granularity_bytes = 0, min_bytes_for_wide_part = 0''')
        srv.query(f"INSERT INTO oclerk_str SELECT o_clerk FROM file('oclerk_45m.parquet', Parquet)", {'max_threads': 64})
        srv.query('OPTIMIZE TABLE oclerk_str FINAL')
        storage_meta['oclerk_str'] = table_storage_stats(srv, 'oclerk_str')
    finally:
        srv.stop()

    # Build oclerk_d65536_s0, oclerk_d8192_s0, oclerk_d8192_s1 with exact startup configs via identical pipeline!
    for tname, cap, sflag in [('oclerk_d65536_s0', 65536, 0), ('oclerk_d8192_s0', 8192, 0), ('oclerk_d8192_s1', 8192, 1)]:
        srv = CHServer(topo, CH_ROOT, max_dict_size=cap, single_dict=sflag, max_threads=64)
        srv.start()
        try:
            srv.query(f'DROP TABLE IF EXISTS {tname}')
            srv.query(f'''CREATE TABLE {tname} (s LowCardinality(String) CODEC(LZ4)) ENGINE = MergeTree ORDER BY tuple()
                          SETTINGS index_granularity = 8192, index_granularity_bytes = 0, min_bytes_for_wide_part = 0''')
            srv.query(f"INSERT INTO {tname} SELECT o_clerk FROM file('oclerk_45m.parquet', Parquet)", {'max_threads': 64})
            srv.query(f'OPTIMIZE TABLE {tname} FINAL')
            storage_meta[tname] = table_storage_stats(srv, tname)
            print(f'  Built {tname} (cap={cap}, s={sflag}): {storage_meta[tname]["total_bin_mib"]:.2f} MiB, streams={storage_meta[tname]["stream_bytes"]}', flush=True)
        finally:
            srv.stop()

    # Verify canonical result equivalence across str / lc_pres / lc_cast before timing!
    print('=== Step 2: Equivalence Check Across All Single-Factor Arms ===', flush=True)
    sample_vals = {}
    srv = CHServer(topo, CH_ROOT, max_dict_size=1048576, single_dict=0, max_threads=64)
    srv.start()
    try:
        for L in [8, 24, 64, 128]:
            if L <= 32:
                q = f'SELECT substring(hex(sipHash128(42::UInt64, 1::UInt64)), 1, {L})'
            elif L <= 64:
                q = f'SELECT substring(concat(hex(sipHash128(42::UInt64, 1::UInt64)), hex(sipHash128(42::UInt64, 2::UInt64))), 1, {L})'
            else:
                q = f'SELECT substring(concat(hex(sipHash128(42::UInt64, 1::UInt64)), hex(sipHash128(42::UInt64, 2::UInt64)), hex(sipHash128(42::UInt64, 3::UInt64)), hex(sipHash128(42::UInt64, 4::UInt64))), 1, {L})'
            sample_vals[L] = srv.query(q).strip()
        print('  Sample keys (did=42):', {k: v[:16] for k, v in sample_vals.items()}, flush=True)
        for ndv in ndv_list:
            samp = sample_vals[24]
            for op in ['Op1_Expr', 'Op2_GroupBy', 'Op3_FilterEq', 'Op4_Like']:
                r_str = srv.query(build_expr_sql(f'ndv_{ndv}_L24_str', 's', op, samp)).strip()
                r_lcp = srv.query(build_expr_sql(f'ndv_{ndv}_L24_lc', 'toString(s)' if op=='Op1_Expr' else 's', op, samp)).strip()
                r_lcc = srv.query(build_expr_sql(f'ndv_{ndv}_L24_lc', 'CAST(s AS String)', op, samp)).strip()
                assert r_str == r_lcp == r_lcc, f'Equiv mismatch NDV={ndv} {op}: {r_str} vs {r_lcp} vs {r_lcc}'
        print('  ALL NDV x OP EQUIVALENCE CHECKS PASSED (100% exact)', flush=True)
    finally:
        srv.stop()

    # === Step 3: Timed Benchmarks (N=5 Randomized Server Launch Blocks, 64c_1sock) ===
    print('=== Step 3: Timed Single-Factor Matrix (N=5 fresh server launch blocks, 64c_1sock) ===', flush=True)
    N_BLOCKS = 5
    rng = random.Random(202703)
    # Build query task list: (group, key, arm, sql, extra_settings)
    tasks: List[Tuple[str, str, str, str, Dict[str, Any]]] = []
    # 3A: Pure NDV sweep x 4 ops x 3 arms
    for ndv in ndv_list:
        samp = sample_vals[24]
        for op in ['Op1_Expr', 'Op2_GroupBy', 'Op3_FilterEq', 'Op4_Like']:
            tasks.append(('ndv_sweep', f'ndv{ndv}__{op}', 'str',     build_expr_sql(f'ndv_{ndv}_L24_str', 's', op, samp), {}))
            tasks.append(('ndv_sweep', f'ndv{ndv}__{op}', 'lc_pres', build_expr_sql(f'ndv_{ndv}_L24_lc', 'toString(s)' if op=='Op1_Expr' else 's', op, samp), {}))
            tasks.append(('ndv_sweep', f'ndv{ndv}__{op}', 'lc_cast', build_expr_sql(f'ndv_{ndv}_L24_lc', 'CAST(s AS String)', op, samp), {}))
    # 3A-bare: Bare-column decomposition at NDV=3K, 30K, 250K
    for ndv in [3000, 30000, 250000]:
        samp = sample_vals[24]
        for op in ['Bare_Count', 'Bare_Len', 'Bare_Sub1']:
            tasks.append(('bare_decomp', f'ndv{ndv}__{op}', 'str',     build_expr_sql(f'ndv_{ndv}_L24_str', 's', op, samp), {}))
            tasks.append(('bare_decomp', f'ndv{ndv}__{op}', 'lc_pres', build_expr_sql(f'ndv_{ndv}_L24_lc', 's', op, samp), {}))
            tasks.append(('bare_decomp', f'ndv{ndv}__{op}', 'lc_tostr',build_expr_sql(f'ndv_{ndv}_L24_lc', 'toString(s)', op, samp), {}))
            tasks.append(('bare_decomp', f'ndv{ndv}__{op}', 'lc_cast', build_expr_sql(f'ndv_{ndv}_L24_lc', 'CAST(s AS String)', op, samp), {}))
    # 3B: Pure Length sweep at NDV=30K & 250K (L=8, 64, 128; L=24 reuses ndv_sweep!)
    for ndv in [30000, 250000]:
        for L in [8, 64, 128]:
            samp = sample_vals[L]
            for op in ['Op1_Expr', 'Op2_GroupBy']:
                tasks.append(('len_sweep', f'ndv{ndv}_L{L}__{op}', 'str',     build_expr_sql(f'ndv_{ndv}_L{L}_str', 's', op, samp), {}))
                tasks.append(('len_sweep', f'ndv{ndv}_L{L}__{op}', 'lc_pres', build_expr_sql(f'ndv_{ndv}_L{L}_lc', 'toString(s)' if op=='Op1_Expr' else 's', op, samp), {}))
                tasks.append(('len_sweep', f'ndv{ndv}_L{L}__{op}', 'lc_cast', build_expr_sql(f'ndv_{ndv}_L{L}_lc', 'CAST(s AS String)', op, samp), {}))
    # 3C: Block-size sweep & Skew sweep at NDV=250K, L=24B
    samp24 = sample_vals[24]
    for bs in [8192, 65409, 262144]:
        for op in ['Op1_Expr', 'Op2_GroupBy']:
            tasks.append(('block_sweep', f'bs{bs}__{op}', 'str',     build_expr_sql('ndv_250000_L24_str', 's', op, samp24), {'max_block_size': bs}))
            tasks.append(('block_sweep', f'bs{bs}__{op}', 'lc_pres', build_expr_sql('ndv_250000_L24_lc', 'toString(s)' if op=='Op1_Expr' else 's', op, samp24), {'max_block_size': bs}))
            tasks.append(('block_sweep', f'bs{bs}__{op}', 'lc_cast', build_expr_sql('ndv_250000_L24_lc', 'CAST(s AS String)', op, samp24), {'max_block_size': bs}))
    for op in ['Op1_Expr', 'Op2_GroupBy', 'Op4_Like']:
        tasks.append(('skew_ctrl', f'skew250k__{op}', 'str',     build_expr_sql('ndv_250000_L24_skew_str', 's', op, samp24), {}))
        tasks.append(('skew_ctrl', f'skew250k__{op}', 'lc_pres', build_expr_sql('ndv_250000_L24_skew_lc', 'toString(s)' if op=='Op1_Expr' else 's', op, samp24), {}))
        tasks.append(('skew_ctrl', f'skew250k__{op}', 'lc_cast', build_expr_sql('ndv_250000_L24_skew_lc', 'CAST(s AS String)', op, samp24), {}))

    raw_timed: Dict[str, Dict[str, Dict[str, List[float]]]] = {}
    for grp, key, arm, _, _ in tasks:
        raw_timed.setdefault(grp, {}).setdefault(key, {}).setdefault(arm, {'wall': [], 'cpu': [], 'mem': [], 'rcb': []})

    for blk in range(N_BLOCKS):
        srv = CHServer(topo, CH_ROOT, max_dict_size=1048576, single_dict=0, max_threads=64)
        srv.start()
        try:
            order = list(tasks)
            rng.shuffle(order)
            for grp, key, arm, sql, eset in order:
                res = run_timed_ch_query(srv, sql, f'b{blk}_{grp}_{key}_{arm}', warmups=1, reps=3, extra_settings=eset)
                d = raw_timed[grp][key][arm]
                d['wall'].append(res['wall_med_ms'])
                d['cpu'].append(res['cpu_med_ms'])
                d['mem'].append(res['mem_med_mib'])
                d['rcb'].append(res['read_comp_med_mib'])
        finally:
            srv.stop()
        print(f'  Single-Factor block {blk+1}/{N_BLOCKS} done ({time.time()-t0:.1f}s)', flush=True)

    # === Step 4: Clean Same-Path 45M o_clerk Controlled Causal Study (N=5 fresh servers per config for clean VmHWM!) ===
    print('=== Step 4: Clean Same-Path 45M o_clerk Study (N=5 fresh servers per config for clean VmHWM) ===', flush=True)
    oclerk_configs = [
        ('str',       'oclerk_str',       8192,  0),
        ('d8192_s0',  'oclerk_d8192_s0',  8192,  0),
        ('d8192_s1',  'oclerk_d8192_s1',  8192,  1),
        ('d65536_s0', 'oclerk_d65536_s0', 65536, 0),
    ]
    oclerk_raw = {name: {'expr_w': [], 'expr_c': [], 'expr_m': [], 'gb_w': [], 'gb_c': [], 'gb_m': [], 'vmhwm': []} for name, _, _, _ in oclerk_configs}
    for blk in range(N_BLOCKS):
        corder = list(oclerk_configs)
        rng.shuffle(corder)
        for cname, tname, cap, sflag in corder:
            srv = CHServer(topo, CH_ROOT, max_dict_size=cap, single_dict=sflag, max_threads=64)
            srv.start()
            try:
                col_e = 's' if cname == 'str' else 'toString(s)'
                r_expr = run_timed_ch_query(srv, f'SELECT count(), sum(length({col_e})), sum(length(substring({col_e}, 1, 8))), sum(length(substring({col_e}, 7, 8))) FROM {tname}',
                                            f'oc_b{blk}_{cname}_expr', warmups=2, reps=5)
                r_gb   = run_timed_ch_query(srv, f'SELECT count(), sum(c) FROM (SELECT s, count() AS c FROM {tname} GROUP BY s)',
                                            f'oc_b{blk}_{cname}_gb', warmups=2, reps=5)
                vm = srv.vmhwm_mib()
                oclerk_raw[cname]['expr_w'].append(r_expr['wall_med_ms'])
                oclerk_raw[cname]['expr_c'].append(r_expr['cpu_med_ms'])
                oclerk_raw[cname]['expr_m'].append(r_expr['mem_med_mib'])
                oclerk_raw[cname]['gb_w'].append(r_gb['wall_med_ms'])
                oclerk_raw[cname]['gb_c'].append(r_gb['cpu_med_ms'])
                oclerk_raw[cname]['gb_m'].append(r_gb['mem_med_mib'])
                oclerk_raw[cname]['vmhwm'].append(vm)
            finally:
                srv.stop()
        print(f'  o_clerk clean same-path block {blk+1}/{N_BLOCKS} done ({time.time()-t0:.1f}s)', flush=True)

    # === Step 5: Native IFunction.cpp system.trace_log CPU Profiling (Non-Timed) ===
    print('=== Step 5: Native IFunction.cpp system.trace_log CPU Profiling ===', flush=True)
    trace_profiles: Dict[str, Any] = {}
    srv = CHServer(topo, CH_ROOT, max_dict_size=1048576, single_dict=0, max_threads=64)
    srv.start()
    try:
        for ndv in [3000, 30000, 250000, 500000]:
            samp = sample_vals[24]
            for op in ['Op1_Expr', 'Op2_GroupBy', 'Op4_Like']:
                for arm, tbl, expr in [
                    ('str',     f'ndv_{ndv}_L24_str', 's'),
                    ('lc_pres', f'ndv_{ndv}_L24_lc',  'toString(s)' if op=='Op1_Expr' else 's'),
                    ('lc_cast', f'ndv_{ndv}_L24_lc',  'CAST(s AS String)'),
                ]:
                    tag = f'ndv{ndv}_{op}_{arm}'
                    trace_profiles[tag] = profile_query_stacks(srv, build_expr_sql(tbl, expr, op, samp), tag, min_repeats=10)
        # Also profile block_size=8192 vs 262144 on NDV=250K Op1_Expr lc_pres
        for bs in [8192, 65409, 262144]:
            tag = f'ndv250000_bs{bs}_Op1_lc_pres'
            trace_profiles[tag] = profile_query_stacks(
                srv, build_expr_sql('ndv_250000_L24_lc', 'toString(s)', 'Op1_Expr', samp24), tag,
                extra_settings={'max_block_size': bs}, min_repeats=10)
        # Also measure exact per-block distinct keys on NDV=250K across block sizes (for A_prep_block!)
        aprep_block_check = {}
        for ndv in ndv_list:
            # Expected distinct keys in a block of B uniform draws from D = D*(1 - (1-1/D)^B)
            aprep_block_check[str(ndv)] = {
                str(B): {
                    'expected_distinct_in_block': ndv * (1.0 - (1.0 - 1.0/ndv)**B),
                    'a_prep_block_dict_over_distinct': ndv / (ndv * (1.0 - (1.0 - 1.0/ndv)**B)),
                } for B in [8192, 65409, 262144]
            }
    finally:
        srv.stop()

    # === Summarize All Contrasts ===
    summary: Dict[str, Any] = {'ndv_sweep': {}, 'bare_decomp': {}, 'len_sweep': {}, 'block_sweep': {}, 'skew_ctrl': {}, 'oclerk_clean': {}}
    for grp in ['ndv_sweep', 'len_sweep', 'block_sweep', 'skew_ctrl']:
        for key, arms_d in raw_timed[grp].items():
            summary[grp][key] = {
                'abs': {a: {m: statistics.median(arms_d[a][m]) for m in ['wall','cpu','mem','rcb']} for a in ['str','lc_pres','lc_cast']},
                'lc_pres_vs_str': {m: paired_bootstrap_ci(arms_d['lc_pres'][m], arms_d['str'][m]) for m in ['wall','cpu','mem']},
                'lc_cast_vs_str': {m: paired_bootstrap_ci(arms_d['lc_cast'][m], arms_d['str'][m]) for m in ['wall','cpu','mem']},
                'lc_cast_vs_pres':{m: paired_bootstrap_ci(arms_d['lc_cast'][m], arms_d['lc_pres'][m]) for m in ['wall','cpu','mem']},
            }
    for key, arms_d in raw_timed['bare_decomp'].items():
        summary['bare_decomp'][key] = {
            'abs': {a: {m: statistics.median(arms_d[a][m]) for m in ['wall','cpu','mem']} for a in ['str','lc_pres','lc_tostr','lc_cast']},
            'lc_pres_vs_str':  {m: paired_bootstrap_ci(arms_d['lc_pres'][m], arms_d['str'][m]) for m in ['wall','cpu','mem']},
            'lc_tostr_vs_str': {m: paired_bootstrap_ci(arms_d['lc_tostr'][m], arms_d['str'][m]) for m in ['wall','cpu','mem']},
            'lc_cast_vs_str':  {m: paired_bootstrap_ci(arms_d['lc_cast'][m], arms_d['str'][m]) for m in ['wall','cpu','mem']},
        }
    for cname in ['d8192_s0', 'd8192_s1', 'd65536_s0']:
        summary['oclerk_clean'][f'{cname}_vs_str'] = {
            'expr_w': paired_bootstrap_ci(oclerk_raw[cname]['expr_w'], oclerk_raw['str']['expr_w']),
            'expr_c': paired_bootstrap_ci(oclerk_raw[cname]['expr_c'], oclerk_raw['str']['expr_c']),
            'expr_m': paired_bootstrap_ci(oclerk_raw[cname]['expr_m'], oclerk_raw['str']['expr_m']),
            'gb_w':   paired_bootstrap_ci(oclerk_raw[cname]['gb_w'],   oclerk_raw['str']['gb_w']),
            'gb_c':   paired_bootstrap_ci(oclerk_raw[cname]['gb_c'],   oclerk_raw['str']['gb_c']),
            'vmhwm':  paired_bootstrap_ci(oclerk_raw[cname]['vmhwm'],  oclerk_raw['str']['vmhwm']),
        }
    summary['oclerk_clean']['d8192_s0_vs_d65536_s0'] = {
        'expr_w': paired_bootstrap_ci(oclerk_raw['d8192_s0']['expr_w'], oclerk_raw['d65536_s0']['expr_w']),
        'expr_c': paired_bootstrap_ci(oclerk_raw['d8192_s0']['expr_c'], oclerk_raw['d65536_s0']['expr_c']),
        'expr_m': paired_bootstrap_ci(oclerk_raw['d8192_s0']['expr_m'], oclerk_raw['d65536_s0']['expr_m']),
        'vmhwm':  paired_bootstrap_ci(oclerk_raw['d8192_s0']['vmhwm'],  oclerk_raw['d65536_s0']['vmhwm']),
    }

    out = {
        'elapsed_s': time.time() - t0,
        'storage_meta': storage_meta,
        'summary': summary,
        'raw_timed': raw_timed,
        'oclerk_raw': oclerk_raw,
        'trace_profiles': trace_profiles,
        'aprep_block_check': aprep_block_check,
    }
    out_p = REP_DIR / 'p0_3_clickhouse_controlled_summary.json'
    with open(out_p, 'w') as f:
        json.dump(out, f, indent=2)

    print(f'=== P0-3 COMPLETE in {time.time()-t0:.1f}s -> {out_p} ===', flush=True)
    print('\n--- 3A. PURE SINGLE-FACTOR NDV SWEEP (L=24B, 45M rows, d1048576_s0, Op1_Expr & Op2_GroupBy) ---', flush=True)
    for op in ['Op1_Expr', 'Op2_GroupBy', 'Op3_FilterEq', 'Op4_Like']:
        print(f'  [{op}]', flush=True)
        for ndv in ndv_list:
            st = summary['ndv_sweep'][f'ndv{ndv}__{op}']
            dsk = storage_meta[f'ndv_{ndv}_L24_lc']['total_bin_mib'] / storage_meta[f'ndv_{ndv}_L24_str']['total_bin_mib']
            print(f"    NDV={ndv:6d} (disk={dsk:.3f}x): LC_pres/Str W={st['lc_pres_vs_str']['wall']['med_ratio']:.3f}x C={st['lc_pres_vs_str']['cpu']['med_ratio']:.3f}x M={st['lc_pres_vs_str']['mem']['med_ratio']:.2f}x | LC_cast/Str W={st['lc_cast_vs_str']['wall']['med_ratio']:.3f}x C={st['lc_cast_vs_str']['cpu']['med_ratio']:.3f}x M={st['lc_cast_vs_str']['mem']['med_ratio']:.2f}x | CAST/pres W={st['lc_cast_vs_pres']['wall']['med_ratio']:.3f}x", flush=True)

    print('\n--- 3E. NATIVE IFunction.cpp CPU TRACE PROFILE (Op1_Expr LC_pres vs LC_cast vs Str) ---', flush=True)
    for ndv in [3000, 30000, 250000, 500000]:
        for arm in ['str', 'lc_pres', 'lc_cast']:
            tp = trace_profiles[f'ndv{ndv}_Op1_Expr_{arm}']
            pc = tp['pct']
            print(f"  NDV={ndv:6d} {arm:7s} (n={tp['total_samples']:4d}): dictReb={pc['output_dict_rebuild']:5.1f}% exp={pc['fallback_full_expand']:5.1f}% minRemap={pc['dict_minimal_or_remap']:5.1f}% expr={pc['string_expr_kernel']:5.1f}% scan={pc['storage_scan_decode']:5.1f}% agg={pc['aggregation_hash']:4.1f}% other={pc['other_framework']:4.1f}%", flush=True)

    # Clean up /dev/shm ClickHouse staging after archiving summary? Keep until Codex audit finishes!
if __name__ == '__main__':
    main()
