#!/usr/bin/env python3
"""Rev3 ClickHouse Closure Suite (fast HTTP keep-alive, per-block query_log flush, per-part checkpoints):
- W1: Exact generator string-length & NDV verification across all synthetic & o_clerk tables.
- W4: 24-frame caller-disambiguated stack profiler separating dict_compaction,
      input_minimal_extract, and output_dict_rebuild + direct causal StrOut vs NumOut ablation
      using TRUE unmodified bare s (plus explicit bare s vs toString(s) vs CAST comparison)
      + N=5 timed true-bare Op1_Expr NDV sweep (1K..500K), block-size sweep (8K/65K/262K bare vs toString),
      and o_clerk true-bare expr check.
- W3/W6: Real variable-length workloads (IMDb movie_info.info 14.8M, ClickBench hits.URL 20M)
      with clean separation of 4-way physical storage (Str/LC x LZ4/ZSTD1) and
      same-storage execution-time CAST vs bare s.
- W6: Second hardware configuration (8c_l3_0: 8 cores, single 32 MiB L3 CCD) NDV sweep.
"""
import http.client, json, os, random, statistics, subprocess, sys, time, urllib.parse
from pathlib import Path
from typing import Any, Dict, List, Optional

sys.path.insert(0, '/root/phase0_memsnap/vldb_paper/rev2_vldb/scripts')
import run_p0_3_clickhouse_controlled as p03
sys.path.insert(0, '/root/phase0_memsnap/vldb_paper/full_v1/scripts')
import common_affinity as ca

REV2 = Path('/root/phase0_memsnap/vldb_paper/rev2_vldb')
CH_ROOT = p03.CH_ROOT
HTTP_PORT = 19212
OUT_PATH = REV2 / 'reports/rev3_ch_w1_w4_w6_summary.json'
PART_DIR = REV2 / 'reports/rev3_ch_parts'
PART_DIR.mkdir(parents=True, exist_ok=True)

def classify_stack_v3_caller_disambig(frames: List[str]) -> str:
    joined = ' || '.join(frames)
    if any(k in joined for k in ['Dictionary::compact', 'compactIfSharedDictionary', 'compactInplace', 'removeUnused']):
        return 'dict_compaction'
    if any(k in joined for k in ['getMinimalDictionaryEncodedColumn', 'mapUniqueIndex', 'selectIndexImpl']):
        return 'input_minimal_extract'
    if any(k in joined for k in ['ReverseIndex', 'uniqueInsertRange', 'insertRangeFromDictionaryEncodedColumn', 'ColumnUnique']):
        return 'output_dict_rebuild'
    if any(k in joined for k in ['sliceFromLeft', 'LengthImpl', 'MatchImpl', 'sz_find', 'PositionImpl', 'Volnitsky', 'Substring', 'StringSearcher', 'PositionCase', 'FindFirst', 'StringView']):
        return 'string_expr_kernel'
    if any(k in joined for k in ['ColumnString::index', 'convertToFullColumn', 'ColumnLowCardinality::index', 'CastInternal', 'executeWithoutLowCardinalityColumns', 'recursiveRemoveLowCardinality']):
        return 'dict_to_flat_expand'
    if any(k in joined for k in ['LZ4', 'ZSTD', 'CompressedReadBuffer', 'MergeTreeReader', 'SerializationLowCardinality', 'SerializationString', 'deserializeBinary', 'ReadBuffer::readStrict', 'pread', 'AsynchronousReader']):
        return 'storage_scan_decode'
    if any(k in joined for k in ['Aggregator', 'AggregateFunction', 'HashMethod']):
        return 'aggregation_hash'
    return 'other_framework'

class CHServerHTTP(p03.CHServer):
    def __init__(self, topo, base: Path, aff_mode: str = '64c_1sock', max_dict_size: int = 1048576, single_dict: int = 0, max_threads: int = 64):
        super().__init__(topo, base, max_dict_size=max_dict_size, single_dict=single_dict, max_threads=max_threads)
        self.aff_mode = aff_mode
        self._conn: Optional[http.client.HTTPConnection] = None

    def start(self) -> int:
        cfg, _ = p03.write_ch_configs(self.base, self.max_dict_size, self.single_dict, self.max_threads)
        txt = cfg.read_text()
        if '<http_port>' not in txt:
            txt = txt.replace(f'<tcp_port>{p03.PORT}</tcp_port>', f'<tcp_port>{p03.PORT}</tcp_port>\n    <http_port>{HTTP_PORT}</http_port>')
            cfg.write_text(txt)
        cmd = p03.get_numactl_prefix(self.topo, self.aff_mode) + [p03.CH_BIN, 'server', f'--config-file={cfg}']
        self.proc = subprocess.Popen(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        for _ in range(100):
            if self.proc.poll() is not None:
                raise RuntimeError(f'CH died rc={self.proc.returncode}')
            try:
                c = http.client.HTTPConnection('127.0.0.1', HTTP_PORT, timeout=300)
                c.request('POST', '/', body=b'SELECT 1')
                r = c.getresponse()
                body = r.read().decode('utf-8', errors='replace')
                if r.status == 200 and body.strip() == '1':
                    self._conn = c
                    return self.proc.pid
                c.close()
            except Exception:
                pass
            time.sleep(0.15)
        raise RuntimeError('CH HTTP start timeout')

    def stop(self) -> None:
        if self._conn is not None:
            try:
                self._conn.close()
            except Exception:
                pass
            self._conn = None
        super().stop()

    def query(self, sql: str, settings: Optional[Dict[str, Any]] = None) -> str:
        qs = ''
        if settings:
            qs = '?' + urllib.parse.urlencode({k: str(v) for k, v in settings.items()})
        for attempt in range(2):
            try:
                if self._conn is None:
                    self._conn = http.client.HTTPConnection('127.0.0.1', HTTP_PORT, timeout=300)
                self._conn.request('POST', '/' + qs, body=sql.encode('utf-8'))
                resp = self._conn.getresponse()
                body = resp.read().decode('utf-8', errors='replace')
                if resp.status != 200:
                    raise RuntimeError(f'CH HTTP {resp.status} ({sql[:120]}): {body[:500]}')
                return body
            except (http.client.RemoteDisconnected, BrokenPipeError, ConnectionResetError):
                self._conn = None
                if attempt == 1:
                    raise
        raise RuntimeError('unreachable')

def run_block_queries(srv: CHServerHTTP, tasks: List[tuple], block_tag: str, default_threads: int = 64, warmups: int = 1, reps: int = 3) -> Dict[str, Dict[str, Any]]:
    """Execute all tasks in a block over persistent HTTP and fetch all query_log metrics with ONE SYSTEM FLUSH LOGS!"""
    qid_map: Dict[str, List[str]] = {}
    res_map: Dict[str, str] = {}
    all_qids: List[str] = []
    for key, sql, extra in tasks:
        bs = {'max_threads': default_threads, 'query_profiler_cpu_time_period_ns': 0, 'query_profiler_real_time_period_ns': 0}
        if extra:
            bs.update(extra)
        out_ref = None
        for w in range(warmups):
            o = srv.query(sql, dict(bs, log_comment=f'{block_tag}__{key}__w{w}')).strip()
            if out_ref is None:
                out_ref = o
        qids = []
        for r in range(reps):
            qid = f'{block_tag}__{key}__r{r}__{int(time.time()*1e6)}'
            o = srv.query(sql, dict(bs, query_id=qid, log_comment=f'{block_tag}__{key}__r{r}')).strip()
            assert o == out_ref, f'Self-consistency mismatch for {key}: {o} != {out_ref}'
            qids.append(qid)
            all_qids.append(qid)
        qid_map[key] = qids
        res_map[key] = out_ref
    srv.query('SYSTEM FLUSH LOGS query_log')
    qlist = ','.join(f"'{q}'" for q in all_qids)
    rows = [json.loads(ln) for ln in srv.query(f'''
        SELECT query_id, query_duration_ms, memory_usage,
               ProfileEvents['UserTimeMicroseconds'] + ProfileEvents['SystemTimeMicroseconds'] AS cpu_us
        FROM system.query_log
        WHERE type = 'QueryFinish' AND query_id IN ({qlist})
        FORMAT JSONEachRow
    ''').splitlines() if ln.strip()]
    by_qid = {r['query_id']: r for r in rows}
    out = {}
    for key, qids in qid_map.items():
        rws = [by_qid[q] for q in qids]
        assert len(rws) == reps, f'Missing query_log for {key}'
        out[key] = {
            'wall_ms': statistics.median([float(r['query_duration_ms']) for r in rws]),
            'cpu_ms': statistics.median([float(r['cpu_us']) / 1000.0 for r in rws]),
            'mem_mib': statistics.median([float(r['memory_usage']) / (1024.0 * 1024.0) for r in rws]),
            'res': res_map[key],
        }
    return out

def profile_v3_batch(srv: CHServerHTTP, prof_tasks: List[tuple]) -> Dict[str, Any]:
    """Run all trace_log tasks and flush ONCE at the end!"""
    qid_map: Dict[str, List[str]] = {}
    all_qids: List[str] = []
    for tag, sql, extra, reps in prof_tasks:
        bs = {'max_threads': srv.max_threads, 'query_profiler_cpu_time_period_ns': 1000000, 'query_profiler_real_time_period_ns': 0}
        if extra:
            bs.update(extra)
        srv.query(sql, dict(bs, query_profiler_cpu_time_period_ns=0))
        qids = []
        for r in range(reps):
            qid = f'v3_{tag}_r{r}_{int(time.time()*1e6)}'
            srv.query(sql, dict(bs, query_id=qid))
            qids.append(qid)
            all_qids.append(qid)
        qid_map[tag] = qids
        srv.query('SYSTEM FLUSH LOGS trace_log')
    out = {}
    cats = ['output_dict_rebuild', 'input_minimal_extract', 'dict_compaction',
            'string_expr_kernel', 'dict_to_flat_expand', 'storage_scan_decode',
            'aggregation_hash', 'other_framework']
    for tag, qids in qid_map.items():
        qlist = ','.join(f"'{q}'" for q in qids)
        rows = [json.loads(ln) for ln in srv.query(f'''
            SELECT count() AS samples, arraySlice(arrayMap(x -> demangle(addressToSymbol(x)), trace), 1, 24) AS frames
            FROM system.trace_log WHERE trace_type='CPU' AND query_id IN ({qlist})
            GROUP BY frames FORMAT JSONEachRow
        ''').splitlines() if ln.strip()]
        cnts = {c: 0 for c in cats}
        top = []
        tot = 0
        min_cu = rev_idx = only_cu = any_cmp = 0
        for row in rows:
            n = int(row['samples'])
            fr = row['frames']
            j = ' || '.join(fr)
            c = classify_stack_v3_caller_disambig(fr)
            cnts[c] += n; tot += n
            if 'compact' in j.lower(): any_cmp += n
            if c == 'input_minimal_extract' and 'ColumnUnique' in j: min_cu += n
            if c == 'output_dict_rebuild':
                if 'ReverseIndex' in j or 'uniqueInsertRange' in j: rev_idx += n
                else: only_cu += n
            top.append((n, c, fr[:10]))
        top.sort(reverse=True)
        pct = {c: round(100.0 * cnts[c] / tot, 2) if tot else 0.0 for c in cats}
        out[tag] = {
            'total_samples': tot, 'counts': cnts, 'pct': pct,
            'audit_overlap': {
                'input_minimal_extract_containing_ColumnUnique': min_cu,
                'output_dict_rebuild_with_ReverseIndex_or_uniqueInsertRange': rev_idx,
                'output_dict_rebuild_only_ColumnUnique': only_cu,
                'any_frame_containing_compact_substr': any_cmp,
            },
            'top_12_stacks': [{'samples': n, 'pct': round(100.0*n/max(1,tot), 2), 'cat': c, 'frames_top10': fr} for n, c, fr in top[:12]],
        }
    return out

def pack_ci(raw_map, k_num, k_den):
    a, b = raw_map[k_num], raw_map[k_den]
    assert all(x['res'] == y['res'] for x, y in zip(a, b)), f'Mismatch {k_num} vs {k_den}: {a[0]["res"]} vs {b[0]["res"]}'
    return {
        'wall': p03.paired_bootstrap_ci([x['wall_ms'] for x in a], [y['wall_ms'] for y in b]),
        'cpu': p03.paired_bootstrap_ci([x['cpu_ms'] for x in a], [y['cpu_ms'] for y in b]),
        'abs_num': {'wall_med_ms': statistics.median([x['wall_ms'] for x in a]), 'cpu_med_ms': statistics.median([x['cpu_ms'] for x in a])},
        'abs_den': {'wall_med_ms': statistics.median([y['wall_ms'] for y in b]), 'cpu_med_ms': statistics.median([y['cpu_ms'] for y in b])},
    }

def main():
    t0 = time.time()
    topo = ca.discover_topology()
    res: Dict[str, Any] = {'timestamp': time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime())}

    causal_ops = {
        'Causal_StrOut': lambda tbl, e: f'SELECT count(), sum(length(substring({e}, 3, 8))) FROM {tbl}',
        'Causal_NumOut': lambda tbl, e: f"SELECT count(), sum(position({e}, 'A7')) FROM {tbl}",
        'Causal_LenOut': lambda tbl, e: f'SELECT count(), sum(length({e})) FROM {tbl}',
    }

    # =========================================================================
    # PART 1: W1 Verification + W4 Caller-Disambiguated 24-Frame Traces + Real VarLen Storage Meta
    # =========================================================================
    p1_file = PART_DIR / 'part1.json'
    if p1_file.exists():
        print('=== PART 1: RESUMING from saved part1.json ===', flush=True)
        p1_data = json.loads(p1_file.read_text())
        samp24 = p1_data['w1_length_ndv_verification']['ndv_250000_L24_str']['sample']
    else:
      print('=== PART 1: W1 verification + W4 v3 traces + Real VarLen meta ===', flush=True)
      srv = CHServerHTTP(topo, CH_ROOT, aff_mode='64c_1sock', max_dict_size=1048576, single_dict=0, max_threads=64)
      srv.start()
      try:
          all_tbls = sorted(ln.strip() for ln in srv.query('SHOW TABLES').splitlines() if ln.strip())
          w1_tables = [t for t in all_tbls if (t.startswith('ndv_') and t.endswith('_str')) or t == 'oclerk_str']
          w1_check = {}
          for tbl in w1_tables:
              w1_check[tbl] = json.loads(srv.query(f'SELECT count() AS rows, min(length(s)) AS min_len, max(length(s)) AS max_len, uniqExact(s) AS exact_ndv, any(s) AS sample FROM {tbl} FORMAT JSONEachRow').strip())
          samp24 = w1_check['ndv_250000_L24_str']['sample']
          print(f'  W1 verified {len(w1_check)} tables ({time.time()-t0:.1f}s)', flush=True)

          # Build profile batch
          ptasks = []
          for ndv in [30000, 250000, 500000]:
              for op in ['Op1_Expr', 'Op2_GroupBy']:
                  arms = [('str', f'ndv_{ndv}_L24_str', 's'), ('lc_pres_bare', f'ndv_{ndv}_L24_lc', 's'), ('lc_cast', f'ndv_{ndv}_L24_lc', 'CAST(s AS String)')]
                  if op == 'Op1_Expr':
                      arms.insert(2, ('lc_tostr', f'ndv_{ndv}_L24_lc', 'toString(s)'))
                  for arm, tbl, expr in arms:
                      ptasks.append((f'ndv{ndv}_{op}_{arm}', p03.build_expr_sql(tbl, expr, op, samp24), None, 3))
          for bs in [8192, 65536, 262144]:
              ptasks.append((f'ndv250000_bs{bs}_Op1_bare', p03.build_expr_sql('ndv_250000_L24_lc', 's', 'Op1_Expr', samp24), {'max_block_size': bs, 'query_profiler_cpu_time_period_ns': 2000000 if bs==8192 else 1000000}, 2 if bs==8192 else 3))
              ptasks.append((f'ndv250000_bs{bs}_Op1_tostr', p03.build_expr_sql('ndv_250000_L24_lc', 'toString(s)', 'Op1_Expr', samp24), {'max_block_size': bs}, 3))
          for ndv in [30000, 250000, 500000]:
              for opname in ['Causal_StrOut', 'Causal_NumOut']:
                  fn = causal_ops[opname]
                  for arm, tbl, expr in [('str', f'ndv_{ndv}_L24_str', 's'), ('lc_pres_bare', f'ndv_{ndv}_L24_lc', 's'), ('lc_tostr', f'ndv_{ndv}_L24_lc', 'toString(s)'), ('lc_cast', f'ndv_{ndv}_L24_lc', 'CAST(s AS String)')]:
                      ptasks.append((f'ndv{ndv}_{opname}_{arm}', fn(tbl, expr), None, 3))
          all_traces = profile_v3_batch(srv, ptasks)
          w4_traces = {k: v for k, v in all_traces.items() if 'Causal_' not in k}
          w4_causal_traces = {k: v for k, v in all_traces.items() if 'Causal_' in k}
          for k in ['ndv250000_Op1_Expr_lc_pres_bare', 'ndv250000_Op1_Expr_lc_tostr', 'ndv250000_Op1_Expr_lc_cast',
                    'ndv250000_bs8192_Op1_bare', 'ndv250000_bs262144_Op1_bare',
                    'ndv250000_Causal_StrOut_lc_pres_bare', 'ndv250000_Causal_NumOut_lc_pres_bare',
                    'ndv500000_Causal_StrOut_lc_pres_bare', 'ndv500000_Causal_NumOut_lc_pres_bare']:
              t = all_traces[k]; p = t['pct']; ov = t['audit_overlap']
              print(f'  TRACE {k:36s} n={t["total_samples"]:5d} | reb={p["output_dict_rebuild"]:5.1f}% (revIdx={ov["output_dict_rebuild_with_ReverseIndex_or_uniqueInsertRange"]},onlyCU={ov["output_dict_rebuild_only_ColumnUnique"]}) min={p["input_minimal_extract"]:4.1f}% cmp={p["dict_compaction"]:4.1f}% exp={p["dict_to_flat_expand"]:4.1f}%', flush=True)

          real_storage = {}
          for ds in ['imdb_info', 'cb_url20m']:
              for enc in ['str_lz4', 'str_zstd1', 'lc_lz4', 'lc_zstd1']:
                  tname = f'real_{ds}_{enc}'
                  parts = [ln.strip() for ln in srv.query(f"SELECT name FROM system.parts WHERE active AND table='{tname}'").splitlines() if ln.strip()]
                  tdir = CH_ROOT / 'data/data/default' / tname
                  sb = {}
                  for pn in parts:
                      for f in (tdir / pn).iterdir():
                          if f.is_file() and f.name.endswith('.bin'):
                              sb[f.name] = sb.get(f.name, 0) + f.stat().st_size
                  meta = json.loads(srv.query(f'SELECT count() AS rows, uniqExact(s) AS ndv, avg(length(s)) AS avg_len FROM {tname} FORMAT JSONEachRow').strip())
                  real_storage[tname] = {'active_bin_mib': round(sum(sb.values())/(1024*1024), 3), 'stream_bytes': sb, **meta}
          p1_data = {'w1_length_ndv_verification': w1_check, 'w4_traces_v3': w4_traces, 'w4_causal_traces_v3': w4_causal_traces, 'real_varlen_storage': real_storage}
          p1_file.write_text(json.dumps(p1_data, indent=2))
          print(f'=== PART 1 SAVED ({time.time()-t0:.1f}s) ===', flush=True)
      finally:
          srv.stop()

    # =========================================================================
    # PART 2: Timed N=5 64c_1sock (True-bare Op1_Expr NDV + Block-Size bare vs toStr + Causal + Real VarLen)
    # =========================================================================
    print(f'=== PART 2: Timed N=5 64c_1sock ({time.time()-t0:.1f}s) ===', flush=True)
    rng = random.Random(2027041)
    op1_bare_raw: Dict[str, List[Dict[str, Any]]] = {}
    bs_bare_raw: Dict[str, List[Dict[str, Any]]] = {}
    causal_raw: Dict[str, List[Dict[str, Any]]] = {}
    real_raw: Dict[str, List[Dict[str, Any]]] = {}
    for blk in range(5):
        srv = CHServerHTTP(topo, CH_ROOT, aff_mode='64c_1sock', max_dict_size=1048576, single_dict=0, max_threads=64)
        srv.start()
        try:
            tasks = []
            # (A) True-bare Op1_Expr NDV sweep (1K..500K)
            for ndv in [1000, 3000, 10000, 30000, 100000, 250000, 500000]:
                for arm, tbl, expr in [('str', f'ndv_{ndv}_L24_str', 's'), ('lc_pres_bare', f'ndv_{ndv}_L24_lc', 's'), ('lc_cast', f'ndv_{ndv}_L24_lc', 'CAST(s AS String)')]:
                    tasks.append((f'op1__ndv{ndv}__Op1_Expr__{arm}', p03.build_expr_sql(tbl, expr, 'Op1_Expr', samp24), None))
            # (A2) Block-size sweep bare s vs toString(s) vs CAST at NDV=250K
            for bs in [8192, 65536, 262144]:
                for arm, tbl, expr in [('str', 'ndv_250000_L24_str', 's'), ('lc_pres_bare', 'ndv_250000_L24_lc', 's'), ('lc_tostr', 'ndv_250000_L24_lc', 'toString(s)'), ('lc_cast', 'ndv_250000_L24_lc', 'CAST(s AS String)')]:
                    tasks.append((f'bs__bs{bs}__Op1_Expr__{arm}', p03.build_expr_sql(tbl, expr, 'Op1_Expr', samp24), {'max_block_size': bs}))
            # (B) Causal StrOut vs NumOut vs LenOut
            for ndv in [30000, 250000, 500000]:
                for opname, fn in causal_ops.items():
                    for arm, tbl, expr in [('str', f'ndv_{ndv}_L24_str', 's'), ('lc_pres_bare', f'ndv_{ndv}_L24_lc', 's'), ('lc_tostr', f'ndv_{ndv}_L24_lc', 'toString(s)'), ('lc_cast', f'ndv_{ndv}_L24_lc', 'CAST(s AS String)')]:
                        tasks.append((f'causal__ndv{ndv}__{opname}__{arm}', fn(tbl, expr), None))
            # (C) Real varlen 4-way storage + same-storage CAST (TRUE bare s!)
            for ds in ['imdb_info', 'cb_url20m']:
                like_pat = '%http%' if ds == 'cb_url20m' else '%USA%'
                for opname, fn in [
                    ('Expr', lambda t, e: f'SELECT count(), sum(length(substring({e}, 2, 8))) FROM {t}'),
                    ('GroupByPrefix', lambda t, e: f'SELECT count(), sum(c) FROM (SELECT substring({e}, 1, 16) AS k, count() AS c FROM {t} GROUP BY k)'),
                    ('Like', lambda t, e, p=like_pat: f"SELECT count() FROM {t} WHERE {e} LIKE '{p}'"),
                ]:
                    for arm, enc, expr in [
                        ('str_lz4', 'str_lz4', 's'), ('str_zstd1', 'str_zstd1', 's'),
                        ('lc_lz4_pres', 'lc_lz4', 's'), ('lc_lz4_cast', 'lc_lz4', 'CAST(s AS String)'),
                        ('lc_zstd1_pres', 'lc_zstd1', 's'), ('lc_zstd1_cast', 'lc_zstd1', 'CAST(s AS String)'),
                    ]:
                        tasks.append((f'real__{ds}__{opname}__{arm}', fn(f'real_{ds}_{enc}', expr), None))
            rng.shuffle(tasks)
            blk_out = run_block_queries(srv, tasks, f'p2b{blk}', default_threads=64, warmups=1, reps=3)
            for full_k, vals in blk_out.items():
                kind, subk = full_k.split('__', 1)
                dst = {'op1': op1_bare_raw, 'bs': bs_bare_raw, 'causal': causal_raw, 'real': real_raw}[kind]
                dst.setdefault(subk, []).append(vals)
        finally:
            srv.stop()
        print(f'  64c block {blk+1}/5 done ({time.time()-t0:.1f}s)', flush=True)

    # Summarize Part 2 & save checkpoint
    op1_bare_sum = {}
    for ndv in [1000, 3000, 10000, 30000, 100000, 250000, 500000]:
        k = f'ndv{ndv}__Op1_Expr'
        op1_bare_sum[k] = {
            'lc_pres_vs_str': pack_ci(op1_bare_raw, f'{k}__lc_pres_bare', f'{k}__str'),
            'lc_cast_vs_str': pack_ci(op1_bare_raw, f'{k}__lc_cast', f'{k}__str'),
            'lc_cast_vs_lc_pres': pack_ci(op1_bare_raw, f'{k}__lc_cast', f'{k}__lc_pres_bare'),
        }
    bs_bare_sum = {}
    for bs in [8192, 65536, 262144]:
        k = f'bs{bs}__Op1_Expr'
        bs_bare_sum[k] = {
            'bare_vs_str': pack_ci(bs_bare_raw, f'{k}__lc_pres_bare', f'{k}__str'),
            'tostr_vs_str': pack_ci(bs_bare_raw, f'{k}__lc_tostr', f'{k}__str'),
            'cast_vs_str': pack_ci(bs_bare_raw, f'{k}__lc_cast', f'{k}__str'),
        }
    causal_sum = {}
    for ndv in [30000, 250000, 500000]:
        for opname in ['Causal_StrOut', 'Causal_NumOut', 'Causal_LenOut']:
            k = f'ndv{ndv}__{opname}'
            causal_sum[k] = {
                'lc_pres_vs_str': pack_ci(causal_raw, f'{k}__lc_pres_bare', f'{k}__str'),
                'lc_tostr_vs_str': pack_ci(causal_raw, f'{k}__lc_tostr', f'{k}__str'),
                'lc_cast_vs_str': pack_ci(causal_raw, f'{k}__lc_cast', f'{k}__str'),
                'lc_cast_vs_lc_pres': pack_ci(causal_raw, f'{k}__lc_cast', f'{k}__lc_pres_bare'),
            }
    real_sum = {}
    for ds in ['imdb_info', 'cb_url20m']:
        for opname in ['Expr', 'GroupByPrefix', 'Like']:
            k = f'{ds}__{opname}'
            real_sum[k] = {
                'str_zstd1_vs_str_lz4': pack_ci(real_raw, f'{k}__str_zstd1', f'{k}__str_lz4'),
                'str_zstd1_vs_lc_lz4_pres': pack_ci(real_raw, f'{k}__str_zstd1', f'{k}__lc_lz4_pres'),
                'str_zstd1_vs_lc_zstd1_pres': pack_ci(real_raw, f'{k}__str_zstd1', f'{k}__lc_zstd1_pres'),
                'lc_lz4_pres_vs_str_lz4': pack_ci(real_raw, f'{k}__lc_lz4_pres', f'{k}__str_lz4'),
                'lc_lz4_cast_vs_lc_lz4_pres': pack_ci(real_raw, f'{k}__lc_lz4_cast', f'{k}__lc_lz4_pres'),
                'lc_zstd1_cast_vs_lc_zstd1_pres': pack_ci(real_raw, f'{k}__lc_zstd1_cast', f'{k}__lc_zstd1_pres'),
                'lc_lz4_cast_vs_str_lz4': pack_ci(real_raw, f'{k}__lc_lz4_cast', f'{k}__str_lz4'),
                'lc_zstd1_cast_vs_str_zstd1': pack_ci(real_raw, f'{k}__lc_zstd1_cast', f'{k}__str_zstd1'),
            }
    (PART_DIR / 'part2.json').write_text(json.dumps({
        'op1_bare_ndv_summary': op1_bare_sum, 'op1_bare_ndv_raw': op1_bare_raw,
        'bs_bare_vs_tostr_summary': bs_bare_sum, 'bs_bare_vs_tostr_raw': bs_bare_raw,
        'w4_causal_summary': causal_sum, 'w4_causal_raw': causal_raw,
        'w3_w6_real_varlen_summary': real_sum, 'w3_w6_real_varlen_raw': real_raw,
    }, indent=2))
    print(f'=== PART 2 SAVED ({time.time()-t0:.1f}s) ===', flush=True)

    # =========================================================================
    # PART 3: True-bare o_clerk Expr N=5 Check
    # =========================================================================
    print(f'=== PART 3: True-bare o_clerk Expr N=5 ({time.time()-t0:.1f}s) ===', flush=True)
    oclerk_bare_raw: Dict[str, List[Dict[str, Any]]] = {}
    oc_cfgs = [('str', 'oclerk_str', 8192, 0), ('d8192_s0', 'oclerk_d8192_s0', 8192, 0), ('d8192_s1', 'oclerk_d8192_s1', 8192, 1), ('d65536_s0', 'oclerk_d65536_s0', 65536, 0)]
    for blk in range(5):
        corder = list(oc_cfgs); rng.shuffle(corder)
        for cname, tname, cap, sflag in corder:
            srv = CHServerHTTP(topo, CH_ROOT, aff_mode='64c_1sock', max_dict_size=cap, single_dict=sflag, max_threads=64)
            srv.start()
            try:
                otasks = []
                for arm, expr in ([('bare', 's')] if cname == 'str' else [('bare', 's'), ('cast', 'CAST(s AS String)')]):
                    otasks.append((f'{cname}__{arm}', f'SELECT count(), sum(length({expr})), sum(length(substring({expr}, 1, 8))), sum(length(substring({expr}, 7, 8))) FROM {tname}', None))
                out = run_block_queries(srv, otasks, f'p3b{blk}_{cname}', default_threads=64, warmups=1, reps=3)
                for k, v in out.items():
                    oclerk_bare_raw.setdefault(k, []).append(v)
            finally:
                srv.stop()
        print(f'  o_clerk bare block {blk+1}/5 done ({time.time()-t0:.1f}s)', flush=True)
    oclerk_bare_sum = {
        cname: {
            'bare_vs_str': pack_ci(oclerk_bare_raw, f'{cname}__bare', 'str__bare'),
            'cast_vs_str': pack_ci(oclerk_bare_raw, f'{cname}__cast', 'str__bare'),
            'cast_vs_bare': pack_ci(oclerk_bare_raw, f'{cname}__cast', f'{cname}__bare'),
        } for cname in ['d8192_s0', 'd8192_s1', 'd65536_s0']
    }
    (PART_DIR / 'part3.json').write_text(json.dumps({'oclerk_bare_summary': oclerk_bare_sum, 'oclerk_bare_raw': oclerk_bare_raw}, indent=2))

    # =========================================================================
    # PART 4: W6 Second Hardware Configuration (8c_l3_0) ClickHouse NDV Sweep
    # =========================================================================
    print(f'=== PART 4: W6 8c_l3_0 NDV Sweep N=5 ({time.time()-t0:.1f}s) ===', flush=True)
    raw_8c: Dict[str, List[Dict[str, Any]]] = {}
    for blk in range(5):
        srv = CHServerHTTP(topo, CH_ROOT, aff_mode='8c_l3_0', max_dict_size=1048576, single_dict=0, max_threads=8)
        srv.start()
        try:
            tasks = []
            for ndv in [1000, 10000, 30000, 100000, 250000, 500000]:
                for op in ['Op1_Expr', 'Op2_GroupBy']:
                    for arm, tbl, expr in [('str', f'ndv_{ndv}_L24_str', 's'), ('lc_pres_bare', f'ndv_{ndv}_L24_lc', 's'), ('lc_cast', f'ndv_{ndv}_L24_lc', 'CAST(s AS String)')]:
                        tasks.append((f'ndv{ndv}__{op}__{arm}', p03.build_expr_sql(tbl, expr, op, samp24), {'max_threads': 8}))
            rng.shuffle(tasks)
            out = run_block_queries(srv, tasks, f'p4b{blk}', default_threads=8, warmups=1, reps=3)
            for k, v in out.items():
                raw_8c.setdefault(k, []).append(v)
        finally:
            srv.stop()
        print(f'  8c_l3_0 block {blk+1}/5 done ({time.time()-t0:.1f}s)', flush=True)
    sum_8c = {}
    for ndv in [1000, 10000, 30000, 100000, 250000, 500000]:
        for op in ['Op1_Expr', 'Op2_GroupBy']:
            k = f'ndv{ndv}__{op}'
            sum_8c[k] = {
                'lc_pres_vs_str': pack_ci(raw_8c, f'{k}__lc_pres_bare', f'{k}__str'),
                'lc_cast_vs_str': pack_ci(raw_8c, f'{k}__lc_cast', f'{k}__str'),
                'lc_cast_vs_lc_pres': pack_ci(raw_8c, f'{k}__lc_cast', f'{k}__lc_pres_bare'),
            }

    # Print key summaries
    print('=== SUMMARY HIGHLIGHTS ===', flush=True)
    for ndv in [1000, 3000, 10000, 30000, 100000, 250000, 500000]:
        s = op1_bare_sum[f'ndv{ndv}__Op1_Expr']
        print(f'  Op1_bare NDV={ndv:6d}: pres/str={s["lc_pres_vs_str"]["wall"]["med_ratio"]:.3f}W/{s["lc_pres_vs_str"]["cpu"]["med_ratio"]:.3f}C | cast/str={s["lc_cast_vs_str"]["wall"]["med_ratio"]:.3f}W/{s["lc_cast_vs_str"]["cpu"]["med_ratio"]:.3f}C | cast/pres={s["lc_cast_vs_lc_pres"]["wall"]["med_ratio"]:.3f}W/{s["lc_cast_vs_lc_pres"]["cpu"]["med_ratio"]:.3f}C', flush=True)
    for bs in [8192, 65536, 262144]:
        s = bs_bare_sum[f'bs{bs}__Op1_Expr']
        print(f'  BS={bs:6d} (250K): bare/str={s["bare_vs_str"]["wall"]["med_ratio"]:.3f}W/{s["bare_vs_str"]["cpu"]["med_ratio"]:.3f}C | tostr/str={s["tostr_vs_str"]["wall"]["med_ratio"]:.3f}W/{s["tostr_vs_str"]["cpu"]["med_ratio"]:.3f}C | cast/str={s["cast_vs_str"]["wall"]["med_ratio"]:.3f}W/{s["cast_vs_str"]["cpu"]["med_ratio"]:.3f}C', flush=True)
    for ndv in [30000, 250000, 500000]:
        for op in ['Causal_StrOut', 'Causal_NumOut', 'Causal_LenOut']:
            s = causal_sum[f'ndv{ndv}__{op}']
            print(f'  CAUSAL ndv{ndv}_{op:13s}: bare/str={s["lc_pres_vs_str"]["wall"]["med_ratio"]:.3f}W/{s["lc_pres_vs_str"]["cpu"]["med_ratio"]:.3f}C | tostr/str={s["lc_tostr_vs_str"]["wall"]["med_ratio"]:.3f}W/{s["lc_tostr_vs_str"]["cpu"]["med_ratio"]:.3f}C | cast/bare={s["lc_cast_vs_lc_pres"]["wall"]["med_ratio"]:.3f}W/{s["lc_cast_vs_lc_pres"]["cpu"]["med_ratio"]:.3f}C', flush=True)
    for k, s in real_sum.items():
        print(f'  REAL {k:24s}: LC_lz4_pres/Str_lz4={s["lc_lz4_pres_vs_str_lz4"]["wall"]["med_ratio"]:.3f}W/{s["lc_lz4_pres_vs_str_lz4"]["cpu"]["med_ratio"]:.3f}C | same-stor CAST/pres(LZ4)={s["lc_lz4_cast_vs_lc_lz4_pres"]["wall"]["med_ratio"]:.3f}W/{s["lc_lz4_cast_vs_lc_lz4_pres"]["cpu"]["med_ratio"]:.3f}C | StrZ1/LCLZ4={s["str_zstd1_vs_lc_lz4_pres"]["wall"]["med_ratio"]:.3f}W', flush=True)
    for cname, s in oclerk_bare_sum.items():
        print(f'  OCLERK_BARE {cname:10s}: bare/str={s["bare_vs_str"]["wall"]["med_ratio"]:.3f}W/{s["bare_vs_str"]["cpu"]["med_ratio"]:.3f}C | cast/bare={s["cast_vs_bare"]["wall"]["med_ratio"]:.3f}W/{s["cast_vs_bare"]["cpu"]["med_ratio"]:.3f}C', flush=True)
    for ndv in [1000, 10000, 30000, 100000, 250000, 500000]:
        s1, s2 = sum_8c[f'ndv{ndv}__Op1_Expr'], sum_8c[f'ndv{ndv}__Op2_GroupBy']
        print(f'  8c NDV={ndv:6d}: Op1 pres/str={s1["lc_pres_vs_str"]["cpu"]["med_ratio"]:.3f}C cast/str={s1["lc_cast_vs_str"]["cpu"]["med_ratio"]:.3f}C | Op2 pres/str={s2["lc_pres_vs_str"]["cpu"]["med_ratio"]:.3f}C', flush=True)

    res.update(p1_data)
    res.update({
        'op1_bare_ndv_summary': op1_bare_sum, 'op1_bare_ndv_raw': op1_bare_raw,
        'bs_bare_vs_tostr_summary': bs_bare_sum, 'bs_bare_vs_tostr_raw': bs_bare_raw,
        'w4_causal_summary': causal_sum, 'w4_causal_raw': causal_raw,
        'w3_w6_real_varlen_summary': real_sum, 'w3_w6_real_varlen_raw': real_raw,
        'oclerk_bare_summary': oclerk_bare_sum, 'oclerk_bare_raw': oclerk_bare_raw,
        'w6_8c_ndv_summary': sum_8c, 'w6_8c_ndv_raw': raw_8c,
        'elapsed_s': round(time.time() - t0, 1),
    })
    OUT_PATH.write_text(json.dumps(res, indent=2))
    print(f'=== REV3_CH_W1_W4_W6_DONE in {res["elapsed_s"]}s ===', flush=True)

if __name__ == '__main__':
    main()
