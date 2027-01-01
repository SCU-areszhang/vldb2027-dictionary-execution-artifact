#!/usr/bin/env python3
"""Rev3 DuckDB Closure Suite addressing:
- W2: High-selectivity & high-reuse DictFSSTSelect crossover comparing seg_select_only (alpha=1.0, 0.5)
      vs simpler sparse_select_only vs native across e05_clean (67.1M, low-reuse) and a controlled
      high-reuse DictFSST table engineered near DuckDB's 8*D >= seg.count sparse-eligibility ceiling.
- W5: High-power N=15 randomized launch verification of all 18 worst-tail & unadjusted slow_ci queries
      across JOB, ClickBench, and TPC-H + formal one-sided 95% upper-CI & TOST non-inferiority bounds
      across all 178 standard queries.
- W6: Full 113-query unmodified IMDb/JOB counterfactual on second hardware config (8c_l3_0: 8 cores,
      single 32 MiB L3 CCD) + check whether TPC-DS extension is available as an unseen DuckDB workload.
"""
import json, math, os, random, statistics, subprocess, sys, time
from pathlib import Path
from typing import Any, Dict, List, Tuple

sys.path.insert(0, '/root/phase0_memsnap/vldb_paper/rev2_vldb/scripts')
import run_p0_2_standard_counterfactual as m
import run_p0_1_dual_ablation as p01
sys.path.insert(0, '/root/phase0_memsnap/vldb_paper/full_v1/scripts')
import common_affinity as ca

REV2 = Path('/root/phase0_memsnap/vldb_paper/rev2_vldb')
PART_DIR = REV2 / 'reports/rev3_duck_parts'
PART_DIR.mkdir(parents=True, exist_ok=True)
OUT_PATH = REV2 / 'reports/rev3_duckdb_w2_w5_w6_summary.json'
HIGH_REUSE_DB = '/dev/shm/vldb_paper/rev2_vldb/e05_high_reuse.duckdb'

ARMS_W2 = [
    ('native',             {'REV2_POLICY': 'native',        'REV2_FEW_ROWS_CUTOFF': '32'}),
    ('seg_select_only_1',  {'REV2_POLICY': 'segment_aware', 'REV2_SEG_ALPHA': '1.0', 'REV2_FILTER_NATIVE': '1', 'REV2_FEW_ROWS_CUTOFF': '32'}),
    ('seg_select_only_05', {'REV2_POLICY': 'segment_aware', 'REV2_SEG_ALPHA': '0.5', 'REV2_FILTER_NATIVE': '1', 'REV2_FEW_ROWS_CUTOFF': '32'}),
    ('sparse_select_only', {'REV2_POLICY': 'always_sparse', 'REV2_FILTER_NATIVE': '1', 'REV2_FEW_ROWS_CUTOFF': '32'}),
]
ARMS_3 = [a for a in ARMS_W2 if a[0] != 'seg_select_only_05']

def tost_ni_p(num_vals: List[float], den_vals: List[float], delta: float) -> float:
    """One-sided paired t-test on log(num/den) < log(1 + delta) for non-inferiority."""
    n = len(num_vals)
    logs = [math.log(max(a / b, 1e-9)) for a, b in zip(num_vals, den_vals)]
    mean_l = sum(logs) / n
    var_l = sum((x - mean_l) ** 2 for x in logs) / max(1, n - 1)
    se_l = math.sqrt(var_l / n) if var_l > 0 else 0.0
    bound = math.log(1.0 + delta)
    if se_l == 0.0:
        return 0.0 if mean_l < bound else 1.0
    t_stat = (mean_l - bound) / se_l
    if t_stat >= 0.0:
        return 1.0 - 0.5 * m.student_t_two_sided_p(abs(t_stat), n - 1)
    return 0.5 * m.student_t_two_sided_p(abs(t_stat), n - 1)

def build_high_reuse_db(topo):
    """Create a 20M-row DICT_FSST table whose segments sit near DuckDB's 8*D >= seg.count ceiling
    (high intra-segment reuse ~5x-7x while remaining sparse-eligible)."""
    p = Path(HIGH_REUSE_DB)
    if p.exists():
        p.unlink()
    wal = Path(HIGH_REUSE_DB + '.wal')
    if wal.exists():
        wal.unlink()
    # Strategy: ~160B FSST-compressible URL-like strings so each 256KB DICT_FSST block holds ~16K-24K rows
    # with D ~ 3200 distinct strings per segment -> 8*D = 25,600 >= seg.count (100% sparse-eligible!)
    # AND reuse factor ~ 5.5x-7.5x at high selectivity!
    sql = '''
    SET threads = 64;
    SET preserve_insertion_order = true;
    CREATE TABLE e05_hr AS
    WITH base AS (
        SELECT
            i AS row_id,
            (i % 2048)::INTEGER AS vec_rank,
            ((i * 2654435761) % 3200)::INTEGER AS key_id
        FROM range(0, 20000000) t(i)
    )
    SELECT
        row_id,
        vec_rank,
        'https://analytics.example-cloud-service.internal/v2/region/us-west-2/tenant/' ||
        lpad((key_id % 64)::VARCHAR, 3, '0') || '/service/storage-engine/shard-' ||
        lpad(key_id::VARCHAR, 5, '0') || '/payload/segment-metric-record-' ||
        lpad(((key_id * 17) % 997)::VARCHAR, 4, '0') AS s
    FROM base;
    CHECKPOINT;
    '''
    cmd = m.get_numactl_prefix(topo, '64c_1sock') + [m.REL_BIN, HIGH_REUSE_DB]
    subprocess.run(cmd, input=sql, text=True, check=True, capture_output=True)
    # Inspect storage encoding
    info = subprocess.run([m.REL_BIN, '-readonly', '-json', HIGH_REUSE_DB, '-c',
        "SELECT compression, count(*) AS segs, sum(count) AS rows FROM pragma_storage_info('e05_hr') WHERE column_name='s' AND segment_type='VARCHAR' GROUP BY compression;"],
        capture_output=True, text=True, check=True).stdout
    print('  e05_high_reuse storage:', info.strip(), flush=True)
    return json.loads(info)

def main():
    t0 = time.time()
    topo = ca.discover_topology()
    res: Dict[str, Any] = {'timestamp': time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime())}

    # =========================================================================
    # PART A: W2 High-Selectivity & High-Reuse DictFSSTSelect Crossover
    # =========================================================================
    pa_file = PART_DIR / 'partA_w2.json'
    if pa_file.exists():
        print('=== PART A: RESUMING from partA_w2.json ===', flush=True)
        partA = json.loads(pa_file.read_text())
    else:
        print('=== PART A: W2 High-Selectivity & High-Reuse Crossover (e05_clean + e05_high_reuse) ===', flush=True)
        hr_storage = build_high_reuse_db(topo)
        ks = [16, 33, 64, 128, 256, 512, 1024, 1536]
        datasets = [
            ('e05_clean', p01.E05_CLEAN_DB, 'e05_clean'),
            ('e05_high_reuse', HIGH_REUSE_DB, 'e05_hr'),
        ]
        # A1: PROF counters + output equivalence across all k & arms
        prof_w2 = {}
        for ds, dbp, tbl in datasets:
            prof_w2[ds] = {}
            for k in ks:
                for cons, sql in [
                    ('Substr', f'SELECT count(*), sum(ascii(substr(s, 40, 1)) + ascii(substr(s, 110, 1))) FROM {tbl} WHERE vec_rank < {k};'),
                    ('GroupBy', f'SELECT count(*), sum(c) FROM (SELECT s, count(*) AS c FROM {tbl} WHERE vec_rank < {k} GROUP BY s);'),
                ]:
                    qk = f'k{k}_{cons}'
                    prof_w2[ds][qk] = {}
                    ref = None
                    for aname, aenv in ARMS_W2:
                        pf = str(m.LOG_DIR / f'rev3_w2_{ds}_{qk}_{aname}.json')
                        pr, w, c, out_s = m.run_prof_one(topo, dbp, aenv, sql, pf, threads=64)
                        if aname == 'native': ref = out_s
                        else: assert out_s == ref, f'W2 eq mismatch {ds} {qk} {aname}'
                        prof_w2[ds][qk][aname] = {
                            'segments_total': pr.get('segments_total', 0),
                            'segments_dict_fsst': pr.get('segments_dict_fsst', 0),
                            'segments_sparse_eligible': pr.get('segments_sparse_eligible', 0),
                            'segments_built': pr.get('segments_built', 0),
                            'builds_from_select': pr.get('builds_from_select', 0),
                            'total_dict_count_built': pr.get('total_dict_count_built', 0),
                            'rows_accessed': pr.get('rows_accessed', 0),
                            'distinct_accessed': pr.get('distinct_accessed', 0),
                            'total_decoded_entries': pr.get('total_decoded_entries', 0),
                            'sparse_decoded_entries': pr.get('sparse_decoded_entries', 0),
                            'ensure_decoded_entries': pr.get('ensure_decoded_entries', 0),
                            'sparse_copy_vectors': pr.get('sparse_copy_vectors', 0),
                            'dict_vector_emits': pr.get('dict_vector_emits', 0),
                        }
            p0 = prof_w2[ds]['k1536_Substr']['native']
            print(f'  PROF {ds}: segs={p0["segments_total"]} dfsst={p0["segments_dict_fsst"]} elig={p0["segments_sparse_eligible"]} dictTot={p0["total_dict_count_built"]} rows1536={p0["rows_accessed"]}', flush=True)

        # A2: Timed N=5 randomized launches on 64c_1sock
        rng = random.Random(2027051)
        raw_w2 = {}
        sum_w2 = {}
        for ds, dbp, tbl in datasets:
            qs = []
            for k in ks:
                qs.append((f'k{k}_Substr', f'SELECT count(*), sum(ascii(substr(s, 40, 1)) + ascii(substr(s, 110, 1))) FROM {tbl} WHERE vec_rank < {k};'))
                qs.append((f'k{k}_GroupBy', f'SELECT count(*), sum(c) FROM (SELECT s, count(*) AS c FROM {tbl} WHERE vec_rank < {k} GROUP BY s);'))
            raw_w2[ds] = {a: {q: {'wall': [], 'cpu': []} for q, _ in qs} for a, _ in ARMS_W2}
            for blk in range(5):
                ao = list(ARMS_W2); rng.shuffle(ao)
                for aname, aenv in ao:
                    qo = list(qs); rng.shuffle(qo)
                    r = m.run_timed_session(topo, '64c_1sock', 64, dbp, aenv, qo, warmups=1, reps=3)
                    for qid, _ in qs:
                        raw_w2[ds][aname][qid]['wall'].append(r[qid]['wall_med_ms'])
                        raw_w2[ds][aname][qid]['cpu'].append(r[qid]['cpu_med_ms'])
                print(f'  W2 [{ds}] block {blk+1}/5 done ({time.time()-t0:.1f}s)', flush=True)
            sum_w2[ds] = {}
            for qid, _ in qs:
                sum_w2[ds][qid] = {}
                for aname in ['seg_select_only_1', 'seg_select_only_05', 'sparse_select_only']:
                    sum_w2[ds][qid][f'{aname}_vs_native'] = {
                        'wall': m.paired_bootstrap_ci(raw_w2[ds][aname][qid]['wall'], raw_w2[ds]['native'][qid]['wall']),
                        'cpu': m.paired_bootstrap_ci(raw_w2[ds][aname][qid]['cpu'], raw_w2[ds]['native'][qid]['cpu']),
                    }
                sum_w2[ds][qid]['seg1_vs_sparse'] = {
                    'wall': m.paired_bootstrap_ci(raw_w2[ds]['seg_select_only_1'][qid]['wall'], raw_w2[ds]['sparse_select_only'][qid]['wall']),
                    'cpu': m.paired_bootstrap_ci(raw_w2[ds]['seg_select_only_1'][qid]['cpu'], raw_w2[ds]['sparse_select_only'][qid]['cpu']),
                }
                s1 = sum_w2[ds][qid]['seg_select_only_1_vs_native']
                sp = sum_w2[ds][qid]['sparse_select_only_vs_native']
                vs = sum_w2[ds][qid]['seg1_vs_sparse']
                print(f'  W2 {ds:14s} {qid:12s}: seg1/nat={s1["wall"]["med_ratio"]:.3f}W/{s1["cpu"]["med_ratio"]:.3f}C | sp/nat={sp["wall"]["med_ratio"]:.3f}W/{sp["cpu"]["med_ratio"]:.3f}C | seg1/sp={vs["wall"]["med_ratio"]:.3f}W/{vs["cpu"]["med_ratio"]:.3f}C', flush=True)
        partA = {'high_reuse_storage': hr_storage, 'prof': prof_w2, 'summary': sum_w2, 'raw': raw_w2}
        pa_file.write_text(json.dumps(partA, indent=2))
        print(f'=== PART A SAVED ({time.time()-t0:.1f}s) ===', flush=True)

    # =========================================================================
    # PART B: W5 High-Power N=15 Worst-Tail Verification + Formal 178-Query NI Bounds
    # =========================================================================
    pb_file = PART_DIR / 'partB_w5.json'
    if pb_file.exists():
        print('=== PART B: RESUMING from partB_w5.json ===', flush=True)
        partB = json.loads(pb_file.read_text())
    else:
        print(f'=== PART B: W5 N=15 Worst-Tail Audit + Formal 178-Query Non-Inferiority ({time.time()-t0:.1f}s) ===', flush=True)
        job_map = dict(m.load_job_queries())
        cb_map = dict(m.load_cb_queries())
        tpch_map = dict(m.load_tpch_queries())
        n15_targets = [
            ('JOB', m.IMDB_DB, [(q, job_map[q]) for q in ['JOB_2c','JOB_1c','JOB_2b','JOB_2a','JOB_30a','JOB_30b','JOB_12b','JOB_23c','JOB_26c','JOB_4b','JOB_13a']]),
            ('ClickBench', m.CB_DB, [(q, cb_map[q]) for q in ['CB_Q39','CB_Q36','CB_Q42','CB_Q10','CB_Q38','CB_Q28']]),
            ('TPCH_SF30', m.TPCH_DB, [(q, tpch_map[q]) for q in ['TPCH_Q22','TPCH_Q06','TPCH_Q03']]),
        ]
        rng = random.Random(2027052)
        N15 = 15
        raw_n15 = {}
        sum_n15 = {}
        for sname, dbp, qs in n15_targets:
            raw_n15[sname] = {a: {q: {'wall': [], 'cpu': []} for q, _ in qs} for a, _ in ARMS_3}
            for blk in range(N15):
                ao = list(ARMS_3); rng.shuffle(ao)
                for aname, aenv in ao:
                    qo = list(qs); rng.shuffle(qo)
                    r = m.run_timed_session(topo, '64c_1sock', 64, dbp, aenv, qo, warmups=1, reps=3)
                    for qid, _ in qs:
                        raw_n15[sname][aname][qid]['wall'].append(r[qid]['wall_med_ms'])
                        raw_n15[sname][aname][qid]['cpu'].append(r[qid]['cpu_med_ms'])
            print(f'  W5 N=15 [{sname}] done ({time.time()-t0:.1f}s)', flush=True)
            sum_n15[sname] = {}
            for qid, _ in qs:
                sum_n15[sname][qid] = {}
                for aname in ['seg_select_only_1', 'sparse_select_only']:
                    nw, dw = raw_n15[sname][aname][qid]['wall'], raw_n15[sname]['native'][qid]['wall']
                    nc, dc = raw_n15[sname][aname][qid]['cpu'], raw_n15[sname]['native'][qid]['cpu']
                    rw = m.paired_bootstrap_ci(nw, dw)
                    rc = m.paired_bootstrap_ci(nc, dc)
                    rw['tost_ni_5pct_p'] = tost_ni_p(nw, dw, 0.05)
                    rw['tost_ni_10pct_p'] = tost_ni_p(nw, dw, 0.10)
                    rc['tost_ni_5pct_p'] = tost_ni_p(nc, dc, 0.05)
                    rc['tost_ni_10pct_p'] = tost_ni_p(nc, dc, 0.10)
                    sum_n15[sname][qid][aname] = {'wall': rw, 'cpu': rc}
                s1 = sum_n15[sname][qid]['seg_select_only_1']
                sp = sum_n15[sname][qid]['sparse_select_only']
                print(f'  W5-N15 {qid:10s}: segW={s1["wall"]["med_ratio"]:.3f}[{s1["wall"]["ci95_lo"]:.3f},{s1["wall"]["ci95_hi"]:.3f}] C={s1["cpu"]["med_ratio"]:.3f}[{s1["cpu"]["ci95_lo"]:.3f},{s1["cpu"]["ci95_hi"]:.3f}] (NI5p={s1["wall"]["tost_ni_5pct_p"]:.3f}) | spW={sp["wall"]["med_ratio"]:.3f}[{sp["wall"]["ci95_lo"]:.3f},{sp["wall"]["ci95_hi"]:.3f}] C={sp["cpu"]["med_ratio"]:.3f}', flush=True)

        # Formal 178-query non-inferiority table computed from p0_2b_select_only_summary.json
        p2b = json.loads((REV2 / 'reports/p0_2b_select_only_summary.json').read_text())
        ni_178 = {}
        for sname, sd in p2b['summary'].items():
            ni_178[sname] = {}
            for aname in ['seg_select_only_1', 'sparse_select_only']:
                ad = sd[aname]
                pq = ad['per_query']
                hi_w = [v['wall']['ci95_hi'] for v in pq.values()]
                hi_c = [v['cpu']['ci95_hi'] for v in pq.values()]
                n = len(hi_w)
                ni_178[sname][aname] = {
                    'n_queries': n,
                    'suite_wall': ad['total_wall'],
                    'suite_cpu': ad['total_cpu'],
                    'wall_ci95_hi_le_102': sum(x <= 1.02 for x in hi_w),
                    'wall_ci95_hi_le_105': sum(x <= 1.05 for x in hi_w),
                    'wall_ci95_hi_le_110': sum(x <= 1.10 for x in hi_w),
                    'wall_ci95_hi_le_120': sum(x <= 1.20 for x in hi_w),
                    'cpu_ci95_hi_le_102': sum(x <= 1.02 for x in hi_c),
                    'cpu_ci95_hi_le_105': sum(x <= 1.05 for x in hi_c),
                    'cpu_ci95_hi_le_110': sum(x <= 1.10 for x in hi_c),
                    'slower_w_ci_unadj': ad['slower_w_ci'],
                    'slower_w_bh05': ad['slower_w_bh05'],
                    'slower_c_ci_unadj': ad['slower_c_ci'],
                }
        partB = {'n15_summary': sum_n15, 'n15_raw': raw_n15, 'ni_178_n5': ni_178}
        pb_file.write_text(json.dumps(partB, indent=2))
        print(f'=== PART B SAVED ({time.time()-t0:.1f}s) ===', flush=True)

    # =========================================================================
    # PART C: W6 Second Hardware Config (8c_l3_0) Full 113-Query IMDb/JOB
    # =========================================================================
    pc_file = PART_DIR / 'partC_w6_8c_job.json'
    if pc_file.exists():
        print('=== PART C: RESUMING from partC_w6_8c_job.json ===', flush=True)
        partC = json.loads(pc_file.read_text())
    else:
        print(f'=== PART C: W6 8c_l3_0 Full 113-Query IMDb/JOB N=5 ({time.time()-t0:.1f}s) ===', flush=True)
        job_qs = m.load_job_queries()
        qids = [q for q, _ in job_qs]
        rng = random.Random(2027053)
        raw_8c = {a: {q: {'wall': [], 'cpu': []} for q in qids} for a, _ in ARMS_3}
        for blk in range(5):
            ao = list(ARMS_3); rng.shuffle(ao)
            for aname, aenv in ao:
                qo = list(job_qs); rng.shuffle(qo)
                r = m.run_timed_session(topo, '8c_l3_0', 8, m.IMDB_DB, aenv, qo, warmups=1, reps=2)
                for q in qids:
                    raw_8c[aname][q]['wall'].append(r[q]['wall_med_ms'])
                    raw_8c[aname][q]['cpu'].append(r[q]['cpu_med_ms'])
            print(f'  W6 8c_l3_0 JOB block {blk+1}/5 done ({time.time()-t0:.1f}s)', flush=True)
        sum_8c = {}
        for aname in ['seg_select_only_1', 'sparse_select_only']:
            pq = {}
            pws, pcs = [], []
            for q in qids:
                rw = m.paired_bootstrap_ci(raw_8c[aname][q]['wall'], raw_8c['native'][q]['wall'])
                rc = m.paired_bootstrap_ci(raw_8c[aname][q]['cpu'], raw_8c['native'][q]['cpu'])
                pq[q] = {'wall': rw, 'cpu': rc}
                pws.append(rw['p_raw']); pcs.append(rc['p_raw'])
            aw, ac = m.bh_fdr(pws), m.bh_fdr(pcs)
            for i, q in enumerate(qids):
                pq[q]['wall']['q_bh'] = aw[i]; pq[q]['cpu']['q_bh'] = ac[i]
            tot_w_a = [sum(raw_8c[aname][q]['wall'][b] for q in qids) for b in range(5)]
            tot_w_n = [sum(raw_8c['native'][q]['wall'][b] for q in qids) for b in range(5)]
            tot_c_a = [sum(raw_8c[aname][q]['cpu'][b] for q in qids) for b in range(5)]
            tot_c_n = [sum(raw_8c['native'][q]['cpu'][b] for q in qids) for b in range(5)]
            hi_w = [pq[q]['wall']['ci95_hi'] for q in qids]
            sum_8c[aname] = {
                'total_wall': m.paired_bootstrap_ci(tot_w_a, tot_w_n),
                'total_cpu': m.paired_bootstrap_ci(tot_c_a, tot_c_n),
                'faster_w_bh05': sum(1 for q in qids if pq[q]['wall']['med_ratio'] < 1.0 and pq[q]['wall']['q_bh'] < 0.05),
                'slower_w_bh05': sum(1 for q in qids if pq[q]['wall']['med_ratio'] > 1.0 and pq[q]['wall']['q_bh'] < 0.05),
                'faster_w_ci': sum(1 for q in qids if pq[q]['wall']['ci95_hi'] < 1.0),
                'slower_w_ci': sum(1 for q in qids if pq[q]['wall']['ci95_lo'] > 1.0),
                'wall_ni_le_105': sum(x <= 1.05 for x in hi_w),
                'wall_ni_le_110': sum(x <= 1.10 for x in hi_w),
                'best_wall': min(((pq[q]['wall']['med_ratio'], q) for q in qids)),
                'worst_wall': max(((pq[q]['wall']['med_ratio'], q) for q in qids)),
                'per_query': pq,
            }
            tw, tc = sum_8c[aname]['total_wall'], sum_8c[aname]['total_cpu']
            print(f'  8c_l3_0 JOB {aname:18s}: TotW={tw["med_ratio"]:.4f}[{tw["ci95_lo"]:.4f},{tw["ci95_hi"]:.4f}] TotC={tc["med_ratio"]:.4f}[{tc["ci95_lo"]:.4f},{tc["ci95_hi"]:.4f}] BH_W={sum_8c[aname]["faster_w_bh05"]}/{sum_8c[aname]["slower_w_bh05"]} NI5={sum_8c[aname]["wall_ni_le_105"]}/113 NI10={sum_8c[aname]["wall_ni_le_110"]}/113 best={sum_8c[aname]["best_wall"]} worst={sum_8c[aname]["worst_wall"]}', flush=True)
        partC = {'summary': sum_8c, 'raw': raw_8c}
        pc_file.write_text(json.dumps(partC, indent=2))
        print(f'=== PART C SAVED ({time.time()-t0:.1f}s) ===', flush=True)

    # =========================================================================
    # PART D: Quick check for built-in DuckDB tpcds extension (unseen workload)
    # =========================================================================
    p_ext = subprocess.run([m.REL_BIN, ':memory:', '-json', '-c', "SELECT extension_name, loaded, installed FROM duckdb_extensions() WHERE extension_name IN ('tpch', 'tpcds');"],
                           capture_output=True, text=True)
    ext_info = json.loads(p_ext.stdout) if p_ext.returncode == 0 else p_ext.stderr
    print('  DuckDB extensions check:', ext_info, flush=True)

    res.update({
        'w2_high_sel_crossover': partA,
        'w5_non_inferiority': partB,
        'w6_8c_l3_0_job113': partC,
        'duckdb_extensions_check': ext_info,
        'elapsed_s': round(time.time() - t0, 1),
    })
    OUT_PATH.write_text(json.dumps(res, indent=2))
    print(f'=== REV3_DUCKDB_W2_W5_W6_DONE in {res["elapsed_s"]}s -> {OUT_PATH} ===', flush=True)

if __name__ == '__main__':
    main()
