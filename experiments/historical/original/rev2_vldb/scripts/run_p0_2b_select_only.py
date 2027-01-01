#!/usr/bin/env python3
"""P0-2b: Controlled validation of Select-Only scope for Segment-Aware (alpha=1.0) & Always-Sparse
across all 178 standard queries (JOB 113, ClickBench 43, TPC-H SF30 22), N=5 full + N=10 top subset."""
import json, os, random, statistics, sys, time
from pathlib import Path
sys.path.insert(0, '/root/phase0_memsnap/vldb_paper/rev2_vldb/scripts')
import run_p0_2_standard_counterfactual as m
sys.path.insert(0, '/root/phase0_memsnap/vldb_paper/full_v1/scripts')
import common_affinity as ca

ARMS = [
    ('native',             {'REV2_POLICY': 'native',        'REV2_FEW_ROWS_CUTOFF': '32'}),
    ('seg_select_only_1',  {'REV2_POLICY': 'segment_aware', 'REV2_SEG_ALPHA': '1.0', 'REV2_FILTER_NATIVE': '1', 'REV2_FEW_ROWS_CUTOFF': '32'}),
    ('sparse_select_only', {'REV2_POLICY': 'always_sparse', 'REV2_FILTER_NATIVE': '1', 'REV2_FEW_ROWS_CUTOFF': '32'}),
]

def main():
    t0 = time.time()
    topo = ca.discover_topology()
    suites = [
        ('JOB', m.IMDB_DB, m.load_job_queries()),
        ('ClickBench', m.CB_DB, m.load_cb_queries()),
        ('TPCH_SF30', m.TPCH_DB, m.load_tpch_queries()),
    ]
    # 1. PROF census + equivalence for seg_select_only_1 & sparse_select_only vs native
    census = {}
    cb_tie = {'CB_Q17', 'CB_Q24', 'CB_Q30', 'CB_Q31', 'CB_Q32', 'CB_Q38', 'CB_Q39', 'CB_Q40', 'CB_Q41'}
    eq_fail = []
    for sname, db_path, queries in suites:
        census[sname] = {}
        for qid, sql in queries:
            census[sname][qid] = {}
            ref = None
            for aname, aenv in ARMS:
                pf = str(m.LOG_DIR / f'prof2b_{qid}_{aname}.json')
                prof, w, c, out_s = m.run_prof_one(topo, db_path, aenv, sql, pf, threads=64)
                if aname == 'native':
                    ref = out_s
                else:
                    if qid in cb_tie:
                        if len(out_s.splitlines()) != len(ref.splitlines()):
                            eq_fail.append((qid, aname))
                    elif out_s != ref:
                        eq_fail.append((qid, aname))
                census[sname][qid][aname] = {'prof': prof, 'prof_wall_ms': w, 'prof_cpu_ms': c}
        print(f'Phase1 [{sname}] prof+equiv done ({time.time()-t0:.1f}s), eq_fail={len(eq_fail)}', flush=True)
    assert not eq_fail, f'Equivalence failed: {eq_fail}'

    # 2. Timed N=5 across all 178 queries (64c_1sock)
    rng = random.Random(2027022)
    N_FULL = 5
    raw = {}
    for sname, db_path, queries in suites:
        raw[sname] = {a: {q: {'wall': [], 'cpu': []} for q, _ in queries} for a, _ in ARMS}
        for blk in range(N_FULL):
            ao = list(ARMS); rng.shuffle(ao)
            for aname, aenv in ao:
                qo = list(queries); rng.shuffle(qo)
                r = m.run_timed_session(topo, '64c_1sock', 64, db_path, aenv, qo, warmups=1, reps=3)
                for qid, _ in queries:
                    raw[sname][aname][qid]['wall'].append(r[qid]['wall_med_ms'])
                    raw[sname][aname][qid]['cpu'].append(r[qid]['cpu_med_ms'])
            print(f'Phase2 [{sname}] block {blk+1}/{N_FULL} done ({time.time()-t0:.1f}s)', flush=True)

    summary = {}
    for sname, _, queries in suites:
        summary[sname] = {}
        qids = [q for q, _ in queries]
        for aname, _ in ARMS:
            if aname == 'native':
                continue
            pq = {}
            pws, pcs = [], []
            for q in qids:
                rw = m.paired_bootstrap_ci(raw[sname][aname][q]['wall'], raw[sname]['native'][q]['wall'])
                rc = m.paired_bootstrap_ci(raw[sname][aname][q]['cpu'],  raw[sname]['native'][q]['cpu'])
                pq[q] = {'wall': rw, 'cpu': rc}
                pws.append(rw['p_raw']); pcs.append(rc['p_raw'])
            aw, ac = m.bh_fdr(pws), m.bh_fdr(pcs)
            for i, q in enumerate(qids):
                pq[q]['wall']['q_bh'] = aw[i]; pq[q]['cpu']['q_bh'] = ac[i]
            tot_w_a = [sum(raw[sname][aname][q]['wall'][b] for q in qids) for b in range(N_FULL)]
            tot_w_n = [sum(raw[sname]['native'][q]['wall'][b] for q in qids) for b in range(N_FULL)]
            tot_c_a = [sum(raw[sname][aname][q]['cpu'][b] for q in qids) for b in range(N_FULL)]
            tot_c_n = [sum(raw[sname]['native'][q]['cpu'][b] for q in qids) for b in range(N_FULL)]
            bw = min(qids, key=lambda q: pq[q]['wall']['med_ratio'])
            ww = max(qids, key=lambda q: pq[q]['wall']['med_ratio'])
            bc = min(qids, key=lambda q: pq[q]['cpu']['med_ratio'])
            wc = max(qids, key=lambda q: pq[q]['cpu']['med_ratio'])
            summary[sname][aname] = {
                'total_wall': m.paired_bootstrap_ci(tot_w_a, tot_w_n),
                'total_cpu':  m.paired_bootstrap_ci(tot_c_a, tot_c_n),
                'faster_w_ci': sum(1 for q in qids if pq[q]['wall']['ci95_hi'] < 1.0),
                'slower_w_ci': sum(1 for q in qids if pq[q]['wall']['ci95_lo'] > 1.0),
                'faster_w_bh05': sum(1 for q in qids if pq[q]['wall']['med_ratio'] < 1.0 and pq[q]['wall']['q_bh'] < 0.05),
                'slower_w_bh05': sum(1 for q in qids if pq[q]['wall']['med_ratio'] > 1.0 and pq[q]['wall']['q_bh'] < 0.05),
                'faster_c_ci': sum(1 for q in qids if pq[q]['cpu']['ci95_hi'] < 1.0),
                'slower_c_ci': sum(1 for q in qids if pq[q]['cpu']['ci95_lo'] > 1.0),
                'best_wall': (bw, pq[bw]['wall']['med_ratio']),
                'worst_wall': (ww, pq[ww]['wall']['med_ratio']),
                'best_cpu': (bc, pq[bc]['cpu']['med_ratio']),
                'worst_cpu': (wc, pq[wc]['cpu']['med_ratio']),
                'per_query': pq,
            }
            tw, tc = summary[sname][aname]['total_wall'], summary[sname][aname]['total_cpu']
            print(f'SUMMARY {sname:10s} {aname:18s}: TotW={tw["med_ratio"]:.4f}x[{tw["ci95_lo"]:.4f},{tw["ci95_hi"]:.4f}] TotC={tc["med_ratio"]:.4f}x[{tc["ci95_lo"]:.4f},{tc["ci95_hi"]:.4f}] | CI_W={summary[sname][aname]["faster_w_ci"]}/{summary[sname][aname]["slower_w_ci"]} BH_W={summary[sname][aname]["faster_w_bh05"]}/{summary[sname][aname]["slower_w_bh05"]} CI_C={summary[sname][aname]["faster_c_ci"]}/{summary[sname][aname]["slower_c_ci"]} | bestW={bw}:{pq[bw]["wall"]["med_ratio"]:.3f}x worstW={ww}:{pq[ww]["wall"]["med_ratio"]:.3f}x bestC={bc}:{pq[bc]["cpu"]["med_ratio"]:.3f}x worstC={wc}:{pq[wc]["cpu"]["med_ratio"]:.3f}x', flush=True)

    out_p = m.REP_DIR / 'p0_2b_select_only_summary.json'
    json.dump({'elapsed_s': time.time()-t0, 'census': census, 'summary': summary, 'raw': raw}, open(out_p, 'w'))
    print(f'=== P0-2b COMPLETE in {time.time()-t0:.1f}s -> {out_p} ===', flush=True)

if __name__ == '__main__':
    main()
