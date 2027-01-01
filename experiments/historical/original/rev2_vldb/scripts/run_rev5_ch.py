#!/usr/bin/env python3
"""Rev5 ClickHouse: refined decomposition of output-dictionary reconstruction (Reviewer #2, round 2).

The Rev4 classifier grouped every stack under ReverseIndex / uniqueInsertRange / ColumnUnique as
'output_dict_rebuild' and put selectIndexImpl under 'input_minimal_extract'. In the preserved
(bare) path, IFunction.cpp evaluates the function over the block's input dictionary, inserts all
D_in results into a fresh ColumnUnique (each result probes the reverse index; only new values are
appended) and then remaps the block's row indexes through the returned positions
(res_indexes->index(*indexes)), which appears as selectIndexImpl directly under
executeWithoutSparseColumns. This script:
  (1) re-reads the Rev4 trace_log samples (query_id LIKE 'v3_w5_out%') if they are still present and
      re-classifies them with a finer classifier; and
  (2) collects fresh samples (5 reps per arm, 1 ms CPU period) for the same six same-kernel queries
      plus String/CAST controls, classifying them identically;
  (3) counts blocks per query with sum(1/blockSize()).
Non-timed; no measurement used for latency claims.
"""
import json, sys, time
from pathlib import Path
from typing import Any, Dict, List

sys.path.insert(0, '/root/phase0_memsnap/vldb_paper/rev2_vldb/scripts')
import run_p0_3_clickhouse_controlled as p03
import run_rev3_ch_w1_w4_w6 as r3
import run_rev4_ch_w1_w5 as r4
sys.path.insert(0, '/root/phase0_memsnap/vldb_paper/full_v1/scripts')
import common_affinity as ca

REV2 = Path('/root/phase0_memsnap/vldb_paper/rev2_vldb')
OUT_PATH = REV2 / 'reports/rev5_ch_rebuild_decomposition.json'

CATS = ['rebuild_probe_compare', 'rebuild_table_growth', 'rebuild_append_new', 'rebuild_insert_loop',
        'rebuild_other', 'index_remap', 'input_minimal_extract', 'dict_compaction',
        'string_expr_kernel', 'dict_to_flat_expand', 'storage_scan_decode', 'aggregation_hash', 'other_framework']

def classify_v5(frames: List[str]) -> str:
    j = ' || '.join(frames)
    leaf = ' || '.join(frames[:4])
    if any(k in j for k in ['Dictionary::compact', 'compactIfSharedDictionary', 'compactInplace', 'removeUnused']):
        return 'dict_compaction'
    if any(k in j for k in ['getMinimalDictionaryEncodedColumn', 'mapUniqueIndex']):
        return 'input_minimal_extract'
    if any(k in j for k in ['ReverseIndex', 'uniqueInsertRange', 'insertRangeFromDictionaryEncodedColumn', 'ColumnUnique']):
        if 'HashTable' in j and '::resize' in j:
            return 'rebuild_table_growth'
        if any(k in leaf for k in ['insertData', 'ColumnString::insert', 'ColumnVector<unsigned long>::insert']):
            return 'rebuild_append_new'
        if frames and ('uniqueInsertRangeImpl' in frames[0] or 'uniqueInsertRangeFrom' in frames[0]):
            return 'rebuild_insert_loop'
        if 'ReverseIndex' in j:
            return 'rebuild_probe_compare'
        return 'rebuild_other'
    if 'selectIndexImpl' in j or 'ColumnVector<char8_t>::index' in j or 'ColumnVector<unsigned short>::index' in j or 'ColumnVector<unsigned int>::index' in j:
        return 'index_remap'
    old = r3.classify_stack_v3_caller_disambig(frames)
    return old if old in CATS else 'other_framework'

def classify_tags(srv, tag_like: Dict[str, str]) -> Dict[str, Any]:
    out = {}
    for tag, like in tag_like.items():
        rows = [json.loads(ln) for ln in srv.query(f'''
            SELECT count() AS samples, uniqExact(query_id) AS nq,
                   arraySlice(arrayMap(x -> demangle(addressToSymbol(x)), trace), 1, 24) AS frames
            FROM system.trace_log WHERE trace_type='CPU' AND query_id LIKE '{like}'
            GROUP BY frames FORMAT JSONEachRow''', {'allow_introspection_functions': 1}).splitlines() if ln.strip()]
        cnt = {c: 0 for c in CATS}; old = {}
        tot = 0; top = []
        for r in rows:
            n = int(r['samples']); fr = r['frames']
            c = classify_v5(fr); cnt[c] += n; tot += n
            oc = r3.classify_stack_v3_caller_disambig(fr); old[oc] = old.get(oc, 0) + n
            top.append((n, c, fr[:8]))
        top.sort(reverse=True)
        nq = srv.query(f"SELECT uniqExact(query_id) FROM system.trace_log WHERE trace_type='CPU' AND query_id LIKE '{like}'").strip()
        out[tag] = {'total_samples': tot, 'n_queries': int(nq or 0), 'counts_v5': cnt,
                    'pct_v5': {c: round(100.0 * v / tot, 2) if tot else 0.0 for c, v in cnt.items()},
                    'counts_v3_recomputed': old,
                    'top_stacks': [{'samples': n, 'cat': c, 'frames': f} for n, c, f in top[:15]]}
    return out

def main():
    t0 = time.time()
    topo = ca.discover_topology()
    res: Dict[str, Any] = {'timestamp': time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime())}
    srv = r3.CHServerHTTP(topo, p03.CH_ROOT, aff_mode='64c_1sock', max_dict_size=1048576, single_dict=0, max_threads=64)
    srv.start()
    try:
        res['table_audit'] = r4.ensure_w5_tables(srv)
        n_old = srv.query("SELECT count() FROM system.trace_log WHERE query_id LIKE 'v3_w5_out%'").strip()
        res['rev4_samples_present'] = int(n_old or 0)
        print(f'  Rev4 trace samples present: {n_old}', flush=True)
        if res['rev4_samples_present'] > 0:
            tags = {f'w5_out{k}_lc_bare': f'v3_w5_out{k}_lc_bare_r%' for k, _ in r4.W5_OFFSETS}
            for k in [1, 4096, 250000]:
                tags[f'w5_out{k}_lc_cast'] = f'v3_w5_out{k}_lc_cast_r%'
                tags[f'w5_out{k}_str'] = f'v3_w5_out{k}_str_r%'
            res['rev4_reclassified'] = classify_tags(srv, tags)
            for k, _ in r4.W5_OFFSETS:
                t = res['rev4_reclassified'][f'w5_out{k}_lc_bare']
                print(f'  REV4 out={k:6d} n={t["total_samples"]:5d} q={t["n_queries"]} ' + ' '.join(f'{c[:14]}={t["pct_v5"][c]:.1f}' for c in CATS[:6]), flush=True)
        # fresh samples
        stamp = int(time.time())
        bs = {'max_threads': 64, 'query_profiler_cpu_time_period_ns': 1000000, 'query_profiler_real_time_period_ns': 0}
        tasks = []
        for k, off in r4.W5_OFFSETS:
            tasks.append((f'w5_out{k}_lc_bare', f'SELECT count(), sum(length(substring(s, {off}, 8))) FROM w5_outcard_lc'))
        for k, off in [(1, 1), (4096, 25), (250000, 41)]:
            tasks.append((f'w5_out{k}_lc_cast', f'SELECT count(), sum(length(substring(CAST(s AS String), {off}, 8))) FROM w5_outcard_lc'))
            tasks.append((f'w5_out{k}_str', f'SELECT count(), sum(length(substring(s, {off}, 8))) FROM w5_outcard_str'))
        cpu = {}
        for tag, sql in tasks:
            srv.query(sql, dict(bs, query_profiler_cpu_time_period_ns=0))
            qids = []
            for r in range(5):
                qid = f'v5_{stamp}_{tag}_r{r}'
                srv.query(sql, dict(bs, query_id=qid)); qids.append(qid)
            cpu[tag] = qids
        srv.query('SYSTEM FLUSH LOGS')
        ql = {}
        for tag, qids in cpu.items():
            qlist = ','.join(f"'{q}'" for q in qids)
            rows = [json.loads(ln) for ln in srv.query(f'''SELECT query_id, query_duration_ms,
                ProfileEvents['UserTimeMicroseconds'] + ProfileEvents['SystemTimeMicroseconds'] AS cpu_us
                FROM system.query_log WHERE type='QueryFinish' AND query_id IN ({qlist}) FORMAT JSONEachRow''').splitlines() if ln.strip()]
            ql[tag] = {'cpu_ms': sorted(float(r['cpu_us']) / 1000.0 for r in rows), 'wall_ms': sorted(float(r['query_duration_ms']) for r in rows)}
        res['fresh_query_log_untimed'] = ql
        res['fresh_reclassified'] = classify_tags(srv, {tag: f'v5_{stamp}_{tag}_r%' for tag, _ in tasks})
        for k, _ in r4.W5_OFFSETS:
            t = res['fresh_reclassified'][f'w5_out{k}_lc_bare']
            print(f'  FRESH out={k:6d} n={t["total_samples"]:5d} ' + ' '.join(f'{c[:14]}={t["pct_v5"][c]:.1f}' for c in CATS[:6]), flush=True)
        # block counts
        blk = srv.query('SELECT count() AS rows, sum(1 / blockSize()) AS blocks FROM w5_outcard_lc FORMAT JSONEachRow', {'max_threads': 64}).strip()
        res['block_count'] = json.loads(blk)
        print(f'  blocks: {blk}', flush=True)
    finally:
        srv.stop()
    res['elapsed_s'] = time.time() - t0
    OUT_PATH.write_text(json.dumps(res, indent=2))
    print(f'REV5_CH_DONE {time.time()-t0:.0f}s', flush=True)

if __name__ == '__main__':
    main()
