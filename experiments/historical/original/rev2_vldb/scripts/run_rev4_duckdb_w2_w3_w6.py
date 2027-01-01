#!/usr/bin/env python3
"""Rev4 DuckDB Closure Suite addressing:
- W2: Orthogonal separation of scan-side dictionary preparation vs expression-level 50%
      vector occupancy dictionary optimization (ExecuteFunctionState::TryExecuteDictionaryExpression,
      CHUNK_FILL_RATIO_THRESHOLD = 0.5) on e05_clean across k in {16, 33, 256, 512, 1024, 1025, 1536}
      with ExprOpt ON (default) vs ExprOpt OFF (REV2_DISABLE_EXPR_DICT_OPT=1) + PROF counters
      + upstream_unmod baseline.
- W3: Complete 2x2 factorial (Native, Select-Only, Filter-Only, All-Path) for BOTH Segment-Aware
      (alpha=1.0) and Always Sparse across ALL 178 unmodified queries (JOB 113, ClickBench 43,
      TPC-H SF30 22) + Filter-Only PROF census & canonical output equivalence.
- W6: Comprehensive comparison against completely UNMODIFIED upstream DuckDB binary
      (duckdb_bdceff3c_rel) inside the exact same randomized launch blocks across all 178 queries
      on 64c_1sock AND all 113 JOB queries on 8c_l3_0 (reporting both policy/upstream_unmod AND
      patched_native/upstream_unmod).
"""
import json, math, os, random, statistics, subprocess, sys, time
from pathlib import Path
from typing import Any, Dict, List, Tuple

sys.path.insert(0, '/root/phase0_memsnap/vldb_paper/rev2_vldb/scripts')
import run_p0_2_standard_counterfactual as m
import run_p0_1_dual_ablation as p01
import run_rev3_duckdb_w2_w5_w6 as r3d
sys.path.insert(0, '/root/phase0_memsnap/vldb_paper/full_v1/scripts')
import common_affinity as ca

REV2 = Path('/root/phase0_memsnap/vldb_paper/rev2_vldb')
PART_DIR = REV2 / 'reports/rev4_duck_parts'
PART_DIR.mkdir(parents=True, exist_ok=True)
OUT_PATH = REV2 / 'reports/rev4_duckdb_w2_w3_w6_summary.json'

def run_timed_session_bin(topo, aff_mode: str, threads: int, db_path: str, binary: str,
                          arm_env: Dict[str, str], queries: List[Tuple[str, str]],
                          warmups: int, reps: int) -> Dict[str, Dict[str, Any]]:
    lines = [f'SET threads = {threads};', '.mode trash', '.timer on 6']
    for qid, sql in queries:
        for w in range(warmups):
            lines.append(f'.print __TAG__ {qid} w {w}')
            lines.append(sql)
        for r in range(reps):
            lines.append(f'.print __TAG__ {qid} r {r}')
            lines.append(sql)
    stdin_txt = '\n'.join(lines) + '\n'
    cmd = m.get_numactl_prefix(topo, aff_mode) + [binary, '-readonly', db_path]
    env = os.environ.copy()
    env.update(arm_env)
    p = subprocess.run(cmd, input=stdin_txt, env=env, capture_output=True, text=True)
    if p.returncode != 0:
        raise RuntimeError(f'run_timed_session_bin failed rc={p.returncode} ({binary}): {p.stderr[:500]}')
    cur_q, cur_ph = None, None
    data = {qid: {'w': [], 'c': []} for qid, _ in queries}
    for ln in p.stdout.splitlines():
        if ln.startswith('__TAG__ '):
            parts = ln.split()
            cur_q, cur_ph = parts[1], parts[2]
            continue
        mt = m.TIMER_RE.search(ln)
        if mt and cur_q and cur_ph == 'r':
            data[cur_q]['w'].append(float(mt.group(1)) * 1000.0)
            data[cur_q]['c'].append((float(mt.group(2)) + float(mt.group(3))) * 1000.0)
    res = {}
    for qid, _ in queries:
        ws, cs = data[qid]['w'], data[qid]['c']
        assert len(ws) == reps, f'Missing reps for {qid}: got {len(ws)}'
        res[qid] = {
            'wall_med_ms': statistics.median(ws),
            'cpu_med_ms': statistics.median(cs),
            'wall_reps_ms': ws,
            'cpu_reps_ms': cs,
        }
    return res

def run_canonical_check(topo, db_path: str, binary: str, arm_env: Dict[str, str], sql: str) -> str:
    cmd = m.get_numactl_prefix(topo, '64c_1sock') + [binary, '-readonly', '-csv', '-noheader', db_path]
    env = os.environ.copy()
    env.update(arm_env)
    p = subprocess.run(cmd, input=f'SET threads = 64;\n{sql}\n', env=env, capture_output=True, text=True)
    if p.returncode != 0:
        raise RuntimeError(f'canonical check failed: {p.stderr[:400]}')
    return '\n'.join(sorted(p.stdout.splitlines()))

# (arm_name, binary, env_dict)
ARMS_W2 = [
    ('upstream_unmod',  m.ORIG_BIN, {}),
    ('native_eoptON',   m.REL_BIN,  {'REV2_POLICY': 'native',        'REV2_FEW_ROWS_CUTOFF': '32'}),
    ('seg1_eoptON',     m.REL_BIN,  {'REV2_POLICY': 'segment_aware', 'REV2_SEG_ALPHA': '1.0', 'REV2_FILTER_NATIVE': '1', 'REV2_FEW_ROWS_CUTOFF': '32'}),
    ('seg05_eoptON',    m.REL_BIN,  {'REV2_POLICY': 'segment_aware', 'REV2_SEG_ALPHA': '0.5', 'REV2_FILTER_NATIVE': '1', 'REV2_FEW_ROWS_CUTOFF': '32'}),
    ('sparse_eoptON',   m.REL_BIN,  {'REV2_POLICY': 'always_sparse', 'REV2_FILTER_NATIVE': '1', 'REV2_FEW_ROWS_CUTOFF': '32'}),
    ('native_eoptOFF',  m.REL_BIN,  {'REV2_POLICY': 'native',        'REV2_FEW_ROWS_CUTOFF': '32', 'REV2_DISABLE_EXPR_DICT_OPT': '1'}),
    ('seg1_eoptOFF',    m.REL_BIN,  {'REV2_POLICY': 'segment_aware', 'REV2_SEG_ALPHA': '1.0', 'REV2_FILTER_NATIVE': '1', 'REV2_FEW_ROWS_CUTOFF': '32', 'REV2_DISABLE_EXPR_DICT_OPT': '1'}),
    ('seg05_eoptOFF',   m.REL_BIN,  {'REV2_POLICY': 'segment_aware', 'REV2_SEG_ALPHA': '0.5', 'REV2_FILTER_NATIVE': '1', 'REV2_FEW_ROWS_CUTOFF': '32', 'REV2_DISABLE_EXPR_DICT_OPT': '1'}),
    ('sparse_eoptOFF',  m.REL_BIN,  {'REV2_POLICY': 'always_sparse', 'REV2_FILTER_NATIVE': '1', 'REV2_FEW_ROWS_CUTOFF': '32', 'REV2_DISABLE_EXPR_DICT_OPT': '1'}),
]

ARMS_FACTORIAL = [
    ('upstream_unmod',     m.ORIG_BIN, {}),
    ('patched_native',     m.REL_BIN,  {'REV2_POLICY': 'native',        'REV2_FEW_ROWS_CUTOFF': '32'}),
    ('seg_select_only',    m.REL_BIN,  {'REV2_POLICY': 'segment_aware', 'REV2_SEG_ALPHA': '1.0', 'REV2_FILTER_NATIVE': '1', 'REV2_FEW_ROWS_CUTOFF': '32'}),
    ('seg_filter_only',    m.REL_BIN,  {'REV2_POLICY': 'segment_aware', 'REV2_SEG_ALPHA': '1.0', 'REV2_SELECT_NATIVE': '1', 'REV2_FEW_ROWS_CUTOFF': '32'}),
    ('seg_all_path',       m.REL_BIN,  {'REV2_POLICY': 'segment_aware', 'REV2_SEG_ALPHA': '1.0', 'REV2_FEW_ROWS_CUTOFF': '32'}),
    ('sparse_select_only', m.REL_BIN,  {'REV2_POLICY': 'always_sparse', 'REV2_FILTER_NATIVE': '1', 'REV2_FEW_ROWS_CUTOFF': '32'}),
    ('sparse_filter_only', m.REL_BIN,  {'REV2_POLICY': 'always_sparse', 'REV2_SELECT_NATIVE': '1', 'REV2_FEW_ROWS_CUTOFF': '32'}),
    ('sparse_all_path',    m.REL_BIN,  {'REV2_POLICY': 'always_sparse', 'REV2_FEW_ROWS_CUTOFF': '32'}),
]

ARMS_8C = [
    ('upstream_unmod',     m.ORIG_BIN, {}),
    ('patched_native',     m.REL_BIN,  {'REV2_POLICY': 'native',        'REV2_FEW_ROWS_CUTOFF': '32'}),
    ('seg_select_only',    m.REL_BIN,  {'REV2_POLICY': 'segment_aware', 'REV2_SEG_ALPHA': '1.0', 'REV2_FILTER_NATIVE': '1', 'REV2_FEW_ROWS_CUTOFF': '32'}),
    ('sparse_select_only', m.REL_BIN,  {'REV2_POLICY': 'always_sparse', 'REV2_FILTER_NATIVE': '1', 'REV2_FEW_ROWS_CUTOFF': '32'}),
]

def summarize_suite_vs_ref(raw: Dict[str, Dict[str, Dict[str, List[float]]]], qids: List[str],
                           arms: List[str], ref_arm: str, n_blk: int) -> Dict[str, Any]:
    out = {}
    tot_w_ref = [sum(raw[ref_arm][q]['wall'][b] for q in qids) for b in range(n_blk)]
    tot_c_ref = [sum(raw[ref_arm][q]['cpu'][b] for q in qids) for b in range(n_blk)]
    for a in arms:
        if a == ref_arm:
            continue
        pq = {}
        pws, pcs = [], []
        for q in qids:
            rw = m.paired_bootstrap_ci(raw[a][q]['wall'], raw[ref_arm][q]['wall'])
            rc = m.paired_bootstrap_ci(raw[a][q]['cpu'], raw[ref_arm][q]['cpu'])
            pq[q] = {'wall': rw, 'cpu': rc}
            pws.append(rw['p_raw']); pcs.append(rc['p_raw'])
        aw, ac = m.bh_fdr(pws), m.bh_fdr(pcs)
        for i, q in enumerate(qids):
            pq[q]['wall']['q_bh'] = aw[i]; pq[q]['cpu']['q_bh'] = ac[i]
        tot_w_a = [sum(raw[a][q]['wall'][b] for q in qids) for b in range(n_blk)]
        tot_c_a = [sum(raw[a][q]['cpu'][b] for q in qids) for b in range(n_blk)]
        tw = m.paired_bootstrap_ci(tot_w_a, tot_w_ref)
        tc = m.paired_bootstrap_ci(tot_c_a, tot_c_ref)
        tw['tost_ni_2pct_p'] = r3d.tost_ni_p(tot_w_a, tot_w_ref, 0.02)
        tw['tost_ni_5pct_p'] = r3d.tost_ni_p(tot_w_a, tot_w_ref, 0.05)
        hi_w = [pq[q]['wall']['ci95_hi'] for q in qids]
        out[a] = {
            'total_wall': tw,
            'total_cpu': tc,
            'abs_wall_med_ms': statistics.median(tot_w_a),
            'ref_wall_med_ms': statistics.median(tot_w_ref),
            'abs_cpu_med_ms': statistics.median(tot_c_a),
            'ref_cpu_med_ms': statistics.median(tot_c_ref),
            'faster_w_bh05': sum(1 for q in qids if pq[q]['wall']['med_ratio'] < 1.0 and pq[q]['wall']['q_bh'] < 0.05),
            'slower_w_bh05': sum(1 for q in qids if pq[q]['wall']['med_ratio'] > 1.0 and pq[q]['wall']['q_bh'] < 0.05),
            'faster_c_bh05': sum(1 for q in qids if pq[q]['cpu']['med_ratio'] < 1.0 and pq[q]['cpu']['q_bh'] < 0.05),
            'slower_c_bh05': sum(1 for q in qids if pq[q]['cpu']['med_ratio'] > 1.0 and pq[q]['cpu']['q_bh'] < 0.05),
            'faster_w_ci': sum(1 for q in qids if pq[q]['wall']['ci95_hi'] < 1.0),
            'slower_w_ci': sum(1 for q in qids if pq[q]['wall']['ci95_lo'] > 1.0),
            'wall_ni_le_105': sum(x <= 1.05 for x in hi_w),
            'wall_ni_le_110': sum(x <= 1.10 for x in hi_w),
            'best_wall': min(((pq[q]['wall']['med_ratio'], q) for q in qids)),
            'worst_wall': max(((pq[q]['wall']['med_ratio'], q) for q in qids)),
            'per_query': pq,
        }
    return out

def compute_factorial_interaction(raw: Dict[str, Dict[str, Dict[str, List[float]]]], qids: List[str],
                                  family: str, ref_arm: str, n_blk: int) -> Dict[str, Any]:
    """Compute multiplicative 2x2 factorial interaction = (All * Ref) / (SelOnly * FltOnly)."""
    sel_a = f'{family}_select_only'
    flt_a = f'{family}_filter_only'
    all_a = f'{family}_all_path'
    def agg(arm, metric):
        return [sum(raw[arm][q][metric][b] for q in qids) for b in range(n_blk)]
    out = {}
    for metric in ('wall', 'cpu'):
        v_ref = agg(ref_arm, metric)
        v_sel = agg(sel_a, metric)
        v_flt = agg(flt_a, metric)
        v_all = agg(all_a, metric)
        num = [a * r for a, r in zip(v_all, v_ref)]
        den = [s * f for s, f in zip(v_sel, v_flt)]
        out[metric] = {
            'select_only_vs_ref': m.paired_bootstrap_ci(v_sel, v_ref),
            'filter_only_vs_ref': m.paired_bootstrap_ci(v_flt, v_ref),
            'all_path_vs_ref': m.paired_bootstrap_ci(v_all, v_ref),
            'interaction_ratio': m.paired_bootstrap_ci(num, den),
        }
    return out

def main():
    t0 = time.time()
    topo = ca.discover_topology()
    res: Dict[str, Any] = {'timestamp': time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime())}

    # =========================================================================
    # PART A: W2 Orthogonal Separation of Scan Prep vs Expression 50% Dict-Opt
    # =========================================================================
    pa_file = PART_DIR / 'partA_w2_expr_opt.json'
    if pa_file.exists():
        print('=== PART A: RESUMING from partA_w2_expr_opt.json ===', flush=True)
        partA = json.loads(pa_file.read_text())
    else:
        print('=== PART A: W2 Scan Preparation vs Expression 50% Dict-Opt (e05_clean) ===', flush=True)
        ks_sub = [16, 33, 256, 512, 1024, 1025, 1536]
        ks_gb  = [512, 1024, 1025, 1536]
        qs = []
        for k in ks_sub:
            qs.append((f'k{k}_Substr', f'SELECT count(*), sum(ascii(substr(s, 40, 1)) + ascii(substr(s, 110, 1))) FROM e05_clean WHERE vec_rank < {k};'))
        for k in ks_gb:
            qs.append((f'k{k}_GroupBy', f'SELECT count(*), sum(c) FROM (SELECT s, count(*) AS c FROM e05_clean WHERE vec_rank < {k} GROUP BY s);'))

        # A1: PROF counters + output equivalence vs upstream_unmod
        prof_w2 = {}
        for qid, sql in qs:
            ref_out = run_canonical_check(topo, p01.E05_CLEAN_DB, m.ORIG_BIN, {}, sql)
            prof_w2[qid] = {}
            for aname, binp, aenv in ARMS_W2:
                if aname == 'upstream_unmod':
                    continue
                pf = str(m.LOG_DIR / f'rev4_w2_{qid}_{aname}.json')
                pr, w, c, out_s = m.run_prof_one(topo, p01.E05_CLEAN_DB, aenv, sql, pf, threads=64)
                assert out_s == ref_out, f'W2 eq mismatch {qid} {aname}'
                prof_w2[qid][aname] = {
                    'segments_built': pr.get('segments_built', 0),
                    'total_decoded_entries': pr.get('total_decoded_entries', 0),
                    'sparse_decoded_entries': pr.get('sparse_decoded_entries', 0),
                    'ensure_decoded_entries': pr.get('ensure_decoded_entries', 0),
                    'sparse_copy_vectors': pr.get('sparse_copy_vectors', 0),
                    'dict_vector_emits': pr.get('dict_vector_emits', 0),
                    'expr_dict_opt_fill_skips': pr.get('expr_dict_opt_fill_skips', 0),
                    'expr_dict_opt_builds': pr.get('expr_dict_opt_builds', 0),
                    'expr_dict_opt_entries_eval': pr.get('expr_dict_opt_entries_eval', 0),
                    'expr_dict_opt_cache_hits': pr.get('expr_dict_opt_cache_hits', 0),
                    'expr_dict_opt_non_dict_input': pr.get('expr_dict_opt_non_dict_input', 0),
                }
        for k in [512, 1024, 1025, 1536]:
            for aname in ['native_eoptON', 'seg1_eoptON', 'sparse_eoptON', 'native_eoptOFF']:
                d = prof_w2[f'k{k}_Substr'][aname]
                print(f'  W2 PROF k={k:4d} {aname:14s}: dec={d["total_decoded_entries"]/1e6:5.2f}M dictVec={d["dict_vector_emits"]:5d} spVec={d["sparse_copy_vectors"]:5d} | exprBuild={d["expr_dict_opt_builds"]:5d} exprHit={d["expr_dict_opt_cache_hits"]:6d} fillSkip={d["expr_dict_opt_fill_skips"]:6d} nonDict={d["expr_dict_opt_non_dict_input"]:6d}', flush=True)

        # A2: Timed N=5 randomized blocks
        rng = random.Random(2027062)
        raw_w2 = {a: {q: {'wall': [], 'cpu': []} for q, _ in qs} for a, _, _ in ARMS_W2}
        for blk in range(5):
            ao = list(ARMS_W2); rng.shuffle(ao)
            for aname, binp, aenv in ao:
                qo = list(qs); rng.shuffle(qo)
                r = run_timed_session_bin(topo, '64c_1sock', 64, p01.E05_CLEAN_DB, binp, aenv, qo, warmups=1, reps=3)
                for qid, _ in qs:
                    raw_w2[aname][qid]['wall'].append(r[qid]['wall_med_ms'])
                    raw_w2[aname][qid]['cpu'].append(r[qid]['cpu_med_ms'])
            print(f'  W2 timed block {blk+1}/5 done ({time.time()-t0:.1f}s)', flush=True)

        sum_w2 = {}
        for qid, _ in qs:
            sum_w2[qid] = {
                'abs_med_ms': {a: {'wall': statistics.median(raw_w2[a][qid]['wall']), 'cpu': statistics.median(raw_w2[a][qid]['cpu'])} for a, _, _ in ARMS_W2},
                'patched_vs_upstream': {
                    'wall': m.paired_bootstrap_ci(raw_w2['native_eoptON'][qid]['wall'], raw_w2['upstream_unmod'][qid]['wall']),
                    'cpu': m.paired_bootstrap_ci(raw_w2['native_eoptON'][qid]['cpu'], raw_w2['upstream_unmod'][qid]['cpu']),
                },
                'expr_opt_effect_on_native': {
                    'wall': m.paired_bootstrap_ci(raw_w2['native_eoptON'][qid]['wall'], raw_w2['native_eoptOFF'][qid]['wall']),
                    'cpu': m.paired_bootstrap_ci(raw_w2['native_eoptON'][qid]['cpu'], raw_w2['native_eoptOFF'][qid]['cpu']),
                },
            }
            for mode, ref in [('eoptON', 'native_eoptON'), ('eoptOFF', 'native_eoptOFF')]:
                for pol in ['seg1', 'seg05', 'sparse']:
                    a = f'{pol}_{mode}'
                    sum_w2[qid][f'{a}_vs_{ref}'] = {
                        'wall': m.paired_bootstrap_ci(raw_w2[a][qid]['wall'], raw_w2[ref][qid]['wall']),
                        'cpu': m.paired_bootstrap_ci(raw_w2[a][qid]['cpu'], raw_w2[ref][qid]['cpu']),
                    }
                    sum_w2[qid][f'{a}_vs_upstream'] = {
                        'wall': m.paired_bootstrap_ci(raw_w2[a][qid]['wall'], raw_w2['upstream_unmod'][qid]['wall']),
                        'cpu': m.paired_bootstrap_ci(raw_w2[a][qid]['cpu'], raw_w2['upstream_unmod'][qid]['cpu']),
                    }
                sum_w2[qid][f'seg1_vs_sparse_{mode}'] = {
                    'wall': m.paired_bootstrap_ci(raw_w2[f'seg1_{mode}'][qid]['wall'], raw_w2[f'sparse_{mode}'][qid]['wall']),
                    'cpu': m.paired_bootstrap_ci(raw_w2[f'seg1_{mode}'][qid]['cpu'], raw_w2[f'sparse_{mode}'][qid]['cpu']),
                }
            if qid.endswith('_Substr'):
                on_sp = sum_w2[qid]['sparse_eoptON_vs_native_eoptON']['cpu']['med_ratio']
                on_s1 = sum_w2[qid]['seg1_eoptON_vs_native_eoptON']['cpu']['med_ratio']
                on_s05 = sum_w2[qid]['seg05_eoptON_vs_native_eoptON']['cpu']['med_ratio']
                off_sp = sum_w2[qid]['sparse_eoptOFF_vs_native_eoptOFF']['cpu']['med_ratio']
                off_s1 = sum_w2[qid]['seg1_eoptOFF_vs_native_eoptOFF']['cpu']['med_ratio']
                off_s05 = sum_w2[qid]['seg05_eoptOFF_vs_native_eoptOFF']['cpu']['med_ratio']
                e_eff = sum_w2[qid]['expr_opt_effect_on_native']['cpu']['med_ratio']
                print(f'  W2 {qid:11s}: ExprOpt(ON/OFF on Nat)={e_eff:.3f}C | ON: sp={on_sp:.3f} s1={on_s1:.3f} s05={on_s05:.3f} | OFF(pure scan): sp={off_sp:.3f} s1={off_s1:.3f} s05={off_s05:.3f}', flush=True)

        # Also explicitly check k=1025 / k=1024 jump on native_eoptON vs native_eoptOFF!
        sum_w2['cliff_1025_over_1024'] = {}
        for aname in ['upstream_unmod', 'native_eoptON', 'native_eoptOFF', 'seg1_eoptON', 'seg1_eoptOFF', 'sparse_eoptON', 'sparse_eoptOFF']:
            sum_w2['cliff_1025_over_1024'][aname] = {
                'wall': m.paired_bootstrap_ci(raw_w2[aname]['k1025_Substr']['wall'], raw_w2[aname]['k1024_Substr']['wall']),
                'cpu': m.paired_bootstrap_ci(raw_w2[aname]['k1025_Substr']['cpu'], raw_w2[aname]['k1024_Substr']['cpu']),
            }
        c_on = sum_w2['cliff_1025_over_1024']['native_eoptON']['cpu']['med_ratio']
        c_off = sum_w2['cliff_1025_over_1024']['native_eoptOFF']['cpu']['med_ratio']
        print(f'  W2 1025/1024 DISCONTINUITY: native_eoptON={c_on:.3f}C vs native_eoptOFF={c_off:.3f}C', flush=True)

        partA = {'prof': prof_w2, 'summary': sum_w2, 'raw': raw_w2}
        pa_file.write_text(json.dumps(partA, indent=2))
        print(f'=== PART A SAVED ({time.time()-t0:.1f}s) ===', flush=True)

    # =========================================================================
    # PART B: W3 Complete 2x2 Factorial + W6 Untouched Upstream (All 178 Queries, 64c_1sock, N=5)
    # =========================================================================
    suites = [
        ('JOB',       m.IMDB_DB, m.load_job_queries(),  'partB1_job113.json',  2),
        ('ClickBench',m.CB_DB,   m.load_cb_queries(),   'partB2_cb43.json',    2),
        ('TPCH_SF30', m.TPCH_DB, m.load_tpch_queries(), 'partB3_tpch22.json',  2),
    ]
    partB: Dict[str, Any] = {}
    arm_names_f = [a for a, _, _ in ARMS_FACTORIAL]

    # B0: Canonical output equivalence + PROF census for new Filter-Only arms across all 178 queries
    pb0_file = PART_DIR / 'partB0_filter_only_prof_eq.json'
    if pb0_file.exists():
        print('=== PART B0: RESUMING from partB0_filter_only_prof_eq.json ===', flush=True)
        partB0 = json.loads(pb0_file.read_text())
    else:
        print(f'=== PART B0: Filter-Only Output Equivalence & PROF Census (178 Qs) ({time.time()-t0:.1f}s) ===', flush=True)
        tie_cb = {'CB_Q17', 'CB_Q24', 'CB_Q30', 'CB_Q31', 'CB_Q32', 'CB_Q38', 'CB_Q39', 'CB_Q40', 'CB_Q41'}
        partB0 = {}
        for sname, dbp, qs, _, _ in suites:
            partB0[sname] = {}
            orig_cache = {qid: run_canonical_check(topo, dbp, m.ORIG_BIN, {}, sql) for qid, sql in qs}
            for aname, _, aenv in [x for x in ARMS_FACTORIAL if x[0] in ('seg_filter_only', 'sparse_filter_only')]:
                builds_tot = elig_tot = waste_tot = 0
                eq_pass = 0
                for qid, sql in qs:
                    pf = str(m.LOG_DIR / f'rev4_b0_{qid}_{aname}.json')
                    pr, _, _, out_a = m.run_prof_one(topo, dbp, aenv, sql, pf, threads=64)
                    out_ref = orig_cache[qid]
                    if sname == 'ClickBench' and qid in tie_cb:
                        assert len(out_a.splitlines()) == len(out_ref.splitlines()), f'Row count mismatch {qid} {aname}'
                    else:
                        assert out_a == out_ref, f'Exact canonical mismatch {qid} {aname}'
                    eq_pass += 1
                    builds_tot += pr.get('segments_built', 0)
                    elig_tot += pr.get('segments_built_eligible', 0)
                    waste_tot += pr.get('wasted_ensure_bytes', 0)
                partB0[sname][aname] = {
                    'eq_verified': eq_pass,
                    'n_queries': len(qs),
                    'segments_built': builds_tot,
                    'segments_built_eligible': elig_tot,
                    'wasted_ensure_mb': round(waste_tot / 1e6, 2),
                }
                print(f'  B0 {sname:10s} {aname:18s}: eq={eq_pass}/{len(qs)} eligBuilds={elig_tot} wasteMB={waste_tot/1e6:.1f}', flush=True)
        pb0_file.write_text(json.dumps(partB0, indent=2))
        print(f'=== PART B0 SAVED ({time.time()-t0:.1f}s) ===', flush=True)

    for sname, dbp, qs, fname, reps_n in suites:
        sf = PART_DIR / fname
        if sf.exists():
            print(f'=== PART B [{sname}]: RESUMING from {fname} ===', flush=True)
            partB[sname] = json.loads(sf.read_text())
            continue
        print(f'=== PART B [{sname}] ({len(qs)} Qs x 8 arms x N=5, warmups=1, reps={reps_n}) ({time.time()-t0:.1f}s) ===', flush=True)
        qids = [q for q, _ in qs]
        rng = random.Random(2027063 + len(qids))
        raw_s = {a: {q: {'wall': [], 'cpu': []} for q in qids} for a in arm_names_f}
        for blk in range(5):
            ao = list(ARMS_FACTORIAL); rng.shuffle(ao)
            for aname, binp, aenv in ao:
                qo = list(qs); rng.shuffle(qo)
                r = run_timed_session_bin(topo, '64c_1sock', 64, dbp, binp, aenv, qo, warmups=1, reps=reps_n)
                for q in qids:
                    raw_s[aname][q]['wall'].append(r[q]['wall_med_ms'])
                    raw_s[aname][q]['cpu'].append(r[q]['cpu_med_ms'])
            print(f'  B [{sname}] block {blk+1}/5 done ({time.time()-t0:.1f}s)', flush=True)

        vs_up = summarize_suite_vs_ref(raw_s, qids, arm_names_f, 'upstream_unmod', 5)
        vs_pn = summarize_suite_vs_ref(raw_s, qids, arm_names_f, 'patched_native', 5)
        fact_up = {fam: compute_factorial_interaction(raw_s, qids, fam, 'upstream_unmod', 5) for fam in ('seg', 'sparse')}
        fact_pn = {fam: compute_factorial_interaction(raw_s, qids, fam, 'patched_native', 5) for fam in ('seg', 'sparse')}

        # Print concise audit table
        pn_w = vs_up['patched_native']['total_wall']
        pn_c = vs_up['patched_native']['total_cpu']
        print(f'  [{sname}] PATCH OVERHEAD (patched_native/upstream_unmod): W={pn_w["med_ratio"]:.4f}[{pn_w["ci95_lo"]:.4f},{pn_w["ci95_hi"]:.4f}] C={pn_c["med_ratio"]:.4f}[{pn_c["ci95_lo"]:.4f},{pn_c["ci95_hi"]:.4f}]', flush=True)
        for a in arm_names_f:
            if a == 'upstream_unmod': continue
            tw, tc = vs_up[a]['total_wall'], vs_up[a]['total_cpu']
            print(f'  [{sname}] {a:18s} vs UPSTREAM: W={tw["med_ratio"]:.4f}[{tw["ci95_lo"]:.4f},{tw["ci95_hi"]:.4f}] C={tc["med_ratio"]:.4f}[{tc["ci95_lo"]:.4f},{tc["ci95_hi"]:.4f}] BH_W={vs_up[a]["faster_w_bh05"]}/{vs_up[a]["slower_w_bh05"]} worst={vs_up[a]["worst_wall"]}', flush=True)
        for fam in ('seg', 'sparse'):
            iw = fact_pn[fam]['wall']['interaction_ratio']
            ic = fact_pn[fam]['cpu']['interaction_ratio']
            print(f'  [{sname}] 2x2 INTERACTION ({fam:6s} vs patched_nat): W={iw["med_ratio"]:.4f}[{iw["ci95_lo"]:.4f},{iw["ci95_hi"]:.4f}] C={ic["med_ratio"]:.4f}[{ic["ci95_lo"]:.4f},{ic["ci95_hi"]:.4f}]', flush=True)

        # Key query 2x2 snapshots
        key_qs = [q for q in ['JOB_18b', 'JOB_15a', 'JOB_13a', 'JOB_2c', 'CB_Q28', 'CB_Q23', 'CB_Q38', 'CB_Q36', 'CB_Q39'] if q in qids]
        key_snap = {}
        for q in key_qs:
            key_snap[q] = {
                'vs_upstream': {a: vs_up[a]['per_query'][q] for a in arm_names_f if a != 'upstream_unmod'},
                'vs_patched':  {a: vs_pn[a]['per_query'][q] for a in arm_names_f if a != 'patched_native'},
            }
            print(f'    KEY {q:8s} vs UPSTREAM (W): pn={vs_up["patched_native"]["per_query"][q]["wall"]["med_ratio"]:.3f} | seg(Sel={vs_up["seg_select_only"]["per_query"][q]["wall"]["med_ratio"]:.3f}, Flt={vs_up["seg_filter_only"]["per_query"][q]["wall"]["med_ratio"]:.3f}, All={vs_up["seg_all_path"]["per_query"][q]["wall"]["med_ratio"]:.3f}) | sp(Sel={vs_up["sparse_select_only"]["per_query"][q]["wall"]["med_ratio"]:.3f}, Flt={vs_up["sparse_filter_only"]["per_query"][q]["wall"]["med_ratio"]:.3f}, All={vs_up["sparse_all_path"]["per_query"][q]["wall"]["med_ratio"]:.3f})', flush=True)

        partB[sname] = {
            'vs_upstream_unmod': vs_up,
            'vs_patched_native': vs_pn,
            'factorial_vs_upstream': fact_up,
            'factorial_vs_patched': fact_pn,
            'key_queries': key_snap,
            'raw': raw_s,
        }
        sf.write_text(json.dumps(partB[sname], indent=2))
        print(f'=== PART B [{sname}] SAVED ({time.time()-t0:.1f}s) ===', flush=True)

    # =========================================================================
    # PART C: W6 Untouched Upstream Check on 8c_l3_0 (113 JOB Queries, N=5)
    # =========================================================================
    pc_file = PART_DIR / 'partC_w6_8c_upstream.json'
    if pc_file.exists():
        print('=== PART C: RESUMING from partC_w6_8c_upstream.json ===', flush=True)
        partC = json.loads(pc_file.read_text())
    else:
        print(f'=== PART C: W6 8c_l3_0 113 JOB Queries vs Untouched Upstream (N=5) ({time.time()-t0:.1f}s) ===', flush=True)
        job_qs = m.load_job_queries()
        qids = [q for q, _ in job_qs]
        arm_names_8c = [a for a, _, _ in ARMS_8C]
        rng = random.Random(2027069)
        raw_8c = {a: {q: {'wall': [], 'cpu': []} for q in qids} for a in arm_names_8c}
        for blk in range(5):
            ao = list(ARMS_8C); rng.shuffle(ao)
            for aname, binp, aenv in ao:
                qo = list(job_qs); rng.shuffle(qo)
                r = run_timed_session_bin(topo, '8c_l3_0', 8, m.IMDB_DB, binp, aenv, qo, warmups=1, reps=2)
                for q in qids:
                    raw_8c[aname][q]['wall'].append(r[q]['wall_med_ms'])
                    raw_8c[aname][q]['cpu'].append(r[q]['cpu_med_ms'])
            print(f'  C 8c_l3_0 JOB block {blk+1}/5 done ({time.time()-t0:.1f}s)', flush=True)
        vs_up_8c = summarize_suite_vs_ref(raw_8c, qids, arm_names_8c, 'upstream_unmod', 5)
        vs_pn_8c = summarize_suite_vs_ref(raw_8c, qids, arm_names_8c, 'patched_native', 5)
        for a in arm_names_8c:
            if a == 'upstream_unmod': continue
            tw, tc = vs_up_8c[a]['total_wall'], vs_up_8c[a]['total_cpu']
            print(f'  [8c JOB] {a:18s} vs UPSTREAM: W={tw["med_ratio"]:.4f}[{tw["ci95_lo"]:.4f},{tw["ci95_hi"]:.4f}] C={tc["med_ratio"]:.4f}[{tc["ci95_lo"]:.4f},{tc["ci95_hi"]:.4f}] BH_W={vs_up_8c[a]["faster_w_bh05"]}/{vs_up_8c[a]["slower_w_bh05"]}', flush=True)
        partC = {'vs_upstream_unmod': vs_up_8c, 'vs_patched_native': vs_pn_8c, 'raw': raw_8c}
        pc_file.write_text(json.dumps(partC, indent=2))
        print(f'=== PART C SAVED ({time.time()-t0:.1f}s) ===', flush=True)

    res.update({
        'w2_expr_opt_separation': partA,
        'w3_filter_only_prof_eq': partB0,
        'w3_w6_factorial_178q_64c': partB,
        'w6_8c_job113_upstream': partC,
        'elapsed_s': round(time.time() - t0, 1),
    })
    OUT_PATH.write_text(json.dumps(res, indent=2))
    print(f'=== REV4_DUCKDB_W2_W3_W6_DONE in {res["elapsed_s"]}s -> {OUT_PATH} ===', flush=True)

if __name__ == '__main__':
    main()
