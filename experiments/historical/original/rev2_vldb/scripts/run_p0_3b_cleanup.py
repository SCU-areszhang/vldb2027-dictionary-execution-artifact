#!/usr/bin/env python3
import json, os, random, statistics, subprocess, sys, time
from pathlib import Path

sys.path.insert(0, '/root/phase0_memsnap/vldb_paper/rev2_vldb/scripts')
import run_p0_3_clickhouse_controlled as p03
sys.path.insert(0, '/root/phase0_memsnap/vldb_paper/full_v1/scripts')
import common_affinity as ca

topo = ca.discover_topology()
p_json = Path('/root/phase0_memsnap/vldb_paper/rev2_vldb/reports/p0_3_clickhouse_controlled_summary.json')
d = json.load(open(p_json))

def get_child_server_vmhwm(parent_pid: int) -> float:
    children_path = Path(f'/proc/{parent_pid}/task/{parent_pid}/children')
    pids = [parent_pid]
    if children_path.exists():
        for tok in children_path.read_text().split():
            if tok.isdigit():
                pids.append(int(tok))
    best = 0.0
    for pid in pids:
        st_p = Path(f'/proc/{pid}/status')
        if st_p.exists():
            for ln in st_p.read_text().splitlines():
                if ln.startswith('VmHWM:'):
                    best = max(best, int(ln.split()[1]) / 1024.0)
    return best

def active_part_stream_bytes(srv, table: str) -> dict:
    parts = [ln.strip() for ln in srv.query(f"SELECT name FROM system.parts WHERE active AND table='{table}'").splitlines() if ln.strip()]
    tdir = p03.CH_ROOT / 'data/data/default' / table
    sb = {}
    for pname in parts:
        pdir = tdir / pname
        if pdir.exists():
            for f in pdir.iterdir():
                if f.is_file() and f.name.endswith('.bin'):
                    sb[f.name] = sb.get(f.name, 0) + f.stat().st_size
    return {'active_parts': parts, 'active_stream_bytes': sb, 'active_bin_mib': sum(sb.values()) / (1024*1024)}

def classify_stack_v2(frames: list) -> str:
    joined = ' || '.join(frames)
    if any(k in joined for k in ['ReverseIndex', 'uniqueInsertRange', 'ColumnUnique', 'insertRangeFromDictionaryEncodedColumn']):
        return 'output_dict_rebuild'
    if any(k in joined for k in ['getMinimalDictionaryEncodedColumn', 'mapUniqueIndex', 'selectIndexImpl', 'ColumnLowCardinality::Dictionary::compact', 'compactIfSharedDictionary']):
        return 'minimal_dict_extract'
    if any(k in joined for k in ['sliceFromLeft', 'LengthImpl', 'MatchImpl', 'sz_find', 'PositionImpl', 'Volnitsky', 'Substring', 'StringSearcher']):
        return 'string_expr_kernel'
    if any(k in joined for k in ['ColumnString::index', 'convertToFullColumn', 'ColumnLowCardinality::index', 'CastInternal']):
        return 'dict_to_flat_expand'
    if any(k in joined for k in ['Aggregator', 'AggregateFunction', 'HashMethod']):
        return 'aggregation_hash'
    if any(k in joined for k in ['LZ4', 'ZSTD', 'CompressedReadBuffer', 'MergeTreeReader', 'SerializationLowCardinality', 'SerializationString', 'deserializeBinary', 'ReadBuffer::readStrict', 'pread', 'AsynchronousReader']):
        return 'storage_scan_decode'
    return 'other_framework'

t0 = time.time()
print('=== 1. Active storage + v2 trace_log ===', flush=True)
srv = p03.CHServer(topo, p03.CH_ROOT, max_dict_size=1048576, single_dict=0, max_threads=64)
srv.start()
try:
    active_storage = {tname: active_part_stream_bytes(srv, tname) for tname in sorted(d['storage_meta'].keys())}
    sample24 = srv.query('SELECT substring(hex(sipHash128(42::UInt64, 1::UInt64)), 1, 24)').strip()
    trace_v2 = {}
    def run_prof_v2(sql, tag, extra_settings=None, reps=5):
        bs = {'max_threads': 64, 'query_profiler_cpu_time_period_ns': 1000000, 'query_profiler_real_time_period_ns': 0}
        if extra_settings: bs.update(extra_settings)
        srv.query(sql, dict(bs, query_profiler_cpu_time_period_ns=0))
        qids = []
        for r in range(reps):
            qid = f'v2_{tag}_r{r}_{int(time.time()*1e6)}'
            srv.query(sql, dict(bs, query_id=qid))
            qids.append(qid)
        srv.query('SYSTEM FLUSH LOGS')
        qlist = ','.join(f"'{q}'" for q in qids)
        rows = [json.loads(ln) for ln in srv.query(f'''
            SELECT count() AS samples, arraySlice(arrayMap(x -> demangle(addressToSymbol(x)), trace), 1, 14) AS frames
            FROM system.trace_log WHERE trace_type='CPU' AND query_id IN ({qlist}) GROUP BY frames FORMAT JSONEachRow
        ''').splitlines() if ln.strip()]
        cats = ['output_dict_rebuild','minimal_dict_extract','dict_to_flat_expand','string_expr_kernel','storage_scan_decode','aggregation_hash','other_framework']
        cnts = {c: 0 for c in cats}
        tot = 0
        for row in rows:
            c = classify_stack_v2(row['frames'])
            cnts[c] += int(row['samples'])
            tot += int(row['samples'])
        pct = {c: (100.0 * cnts[c] / tot if tot else 0.0) for c in cats}
        return {'total_samples': tot, 'counts': cnts, 'pct': pct}

    for ndv in [3000, 30000, 250000, 500000]:
        for arm, tbl, expr in [('str', f'ndv_{ndv}_L24_str', 's'), ('lc_pres', f'ndv_{ndv}_L24_lc', 'toString(s)'), ('lc_cast', f'ndv_{ndv}_L24_lc', 'CAST(s AS String)')]:
            tag = f'ndv{ndv}_Op1_Expr_{arm}'
            trace_v2[tag] = run_prof_v2(p03.build_expr_sql(tbl, expr, 'Op1_Expr', sample24), tag, reps=5)
            print(f'  prof {tag}: n={trace_v2[tag]["total_samples"]} ({time.time()-t0:.1f}s)', flush=True)
    for bs in [8192, 65409, 262144]:
        tag = f'ndv250000_bs{bs}_Op1_lc_pres'
        trace_v2[tag] = run_prof_v2(p03.build_expr_sql('ndv_250000_L24_lc', 'toString(s)', 'Op1_Expr', sample24), tag, {'max_block_size': bs}, reps=5)
        print(f'  prof {tag}: n={trace_v2[tag]["total_samples"]} ({time.time()-t0:.1f}s)', flush=True)
finally:
    srv.stop()

print('=== 2. True child server VmHWM on o_clerk (N=5) ===', flush=True)
oc_cfgs = [('str','oclerk_str',8192,0), ('d8192_s0','oclerk_d8192_s0',8192,0), ('d8192_s1','oclerk_d8192_s1',8192,1), ('d65536_s0','oclerk_d65536_s0',65536,0)]
vm_raw = {c[0]: [] for c in oc_cfgs}
rng = random.Random(2027031)
for blk in range(5):
    co = list(oc_cfgs); rng.shuffle(co)
    for cname, tname, cap, sflag in co:
        srv = p03.CHServer(topo, p03.CH_ROOT, max_dict_size=cap, single_dict=sflag, max_threads=64)
        pid = srv.start()
        try:
            col_e = 's' if cname == 'str' else 'toString(s)'
            for _ in range(3):
                srv.query(f'SELECT count(), sum(length({col_e})), sum(length(substring({col_e}, 1, 8))), sum(length(substring({col_e}, 7, 8))) FROM {tname}', {'max_threads': 64})
            vm_raw[cname].append(get_child_server_vmhwm(pid))
        finally:
            srv.stop()
    print(f'  VmHWM block {blk+1}/5 done ({time.time()-t0:.1f}s)', flush=True)

vm_summary = {
    'abs_med_mib': {k: statistics.median(v) for k, v in vm_raw.items()},
    'd8192_s0_vs_str': p03.paired_bootstrap_ci(vm_raw['d8192_s0'], vm_raw['str']),
    'd8192_s1_vs_str': p03.paired_bootstrap_ci(vm_raw['d8192_s1'], vm_raw['str']),
    'd65536_s0_vs_str': p03.paired_bootstrap_ci(vm_raw['d65536_s0'], vm_raw['str']),
    'd8192_s0_vs_d65536_s0': p03.paired_bootstrap_ci(vm_raw['d8192_s0'], vm_raw['d65536_s0']),
}

d['active_storage'] = active_storage
d['trace_profiles_v2'] = trace_v2
d['oclerk_true_vmhwm'] = {'raw': vm_raw, 'summary': vm_summary}
json.dump(d, open(p_json, 'w'), indent=2)
print(f'=== P0_3B_CLEANUP_DONE in {time.time()-t0:.1f}s ===', flush=True)
