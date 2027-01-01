#!/usr/bin/env python3
"""Rev5 DuckDB suite (Reviewer #2, second round).

Part A  Effective expression-reuse window.
        Segment-aware build position is moved with REV2_SEG_ALPHA (build once cumulative sparse rows
        in a segment reach alpha * D). For k in {1025, 1280, 1536, 1792} survivors per 2,048-row vector
        (all above DuckDB's 50% expression-cache occupancy gate) we cross 11 alpha values plus
        Native and Always-Sparse with the expression cache ON/OFF. PROF counters (non-timed) give
        expression builds, entries evaluated, cache hits, dictionary vectors emitted; outputs are
        checked against unmodified upstream. Timed: N=10 randomized blocks, 64c_1sock, 64 threads.

Part B  Negative-control family for the numeric-only ClickBench query.
        All 17 ClickBench queries that touch no DICT_FSST segment (census), 8 factorial arms of Rev4
        plus a duplicate unmodified-upstream arm (A/A), N=20 randomized blocks, same session protocol
        as the Rev4 suite run (warmup 1, reps 2) but restricted to these 17 queries.

Part B2 Hardware-counter check for CB_Q06: perf stat instructions:u / cycles:u / task-clock over
        sessions with 2 warmups + 30 executions, minus a startup-only session, 5 interleaved repeats
        per arm.
"""
import json, os, random, statistics, subprocess, sys, time
from pathlib import Path
from typing import Any, Dict, List, Tuple

sys.path.insert(0, '/root/phase0_memsnap/vldb_paper/rev2_vldb/scripts')
import run_p0_2_standard_counterfactual as m
import run_p0_1_dual_ablation as p01
import run_rev4_duckdb_w2_w3_w6 as r4
sys.path.insert(0, '/root/phase0_memsnap/vldb_paper/full_v1/scripts')
import common_affinity as ca

REV2 = Path('/root/phase0_memsnap/vldb_paper/rev2_vldb')
PART_DIR = REV2 / 'reports/rev5_duck_parts'
PART_DIR.mkdir(parents=True, exist_ok=True)
LOG_DIR = REV2 / 'logs/rev5'
LOG_DIR.mkdir(parents=True, exist_ok=True)
OUT_PATH = REV2 / 'reports/rev5_duckdb_summary.json'

ALPHAS = [0.125, 0.25, 0.375, 0.5, 0.625, 0.75, 0.875, 1.0, 1.25, 1.5, 2.0]
KS = [1025, 1280, 1536, 1792]
BASE = {'REV2_FEW_ROWS_CUTOFF': '32'}

def arms_partA() -> List[Tuple[str, str, Dict[str, str]]]:
    arms = []
    for mode in ['ON', 'OFF']:
        extra = {} if mode == 'ON' else {'REV2_DISABLE_EXPR_DICT_OPT': '1'}
        arms.append((f'native_{mode}', m.REL_BIN, dict(BASE, REV2_POLICY='native', **extra)))
        for a in ALPHAS:
            arms.append((f'seg{a}_{mode}', m.REL_BIN, dict(BASE, REV2_POLICY='segment_aware', REV2_SEG_ALPHA=str(a), REV2_FILTER_NATIVE='1', **extra)))
        arms.append((f'sparse_{mode}', m.REL_BIN, dict(BASE, REV2_POLICY='always_sparse', REV2_FILTER_NATIVE='1', **extra)))
    return arms

def q_sub(k: int) -> str:
    return f'SELECT count(*), sum(ascii(substr(s, 40, 1)) + ascii(substr(s, 110, 1))) FROM e05_clean WHERE vec_rank < {k};'

PROF_KEYS = ['segments_built', 'total_decoded_entries', 'sparse_decoded_entries', 'ensure_decoded_entries',
             'sparse_copy_vectors', 'dict_vector_emits', 'expr_dict_opt_fill_skips', 'expr_dict_opt_builds',
             'expr_dict_opt_entries_eval', 'expr_dict_opt_cache_hits', 'expr_dict_opt_non_dict_input']

def part_a(topo, t0) -> Dict[str, Any]:
    f = PART_DIR / 'partA_reuse_window.json'
    if f.exists():
        print('=== PART A: resume ===', flush=True)
        return json.loads(f.read_text())
    arms = arms_partA()
    qs = [(f'k{k}_Substr', q_sub(k)) for k in KS]
    prof = {}
    for qid, sql in qs:
        ref = r4.run_canonical_check(topo, p01.E05_CLEAN_DB, m.ORIG_BIN, {}, sql)
        prof[qid] = {}
        for an, _, env in arms:
            pf = str(LOG_DIR / f'A_{qid}_{an}.json')
            pr, _, _, out = m.run_prof_one(topo, p01.E05_CLEAN_DB, env, sql, pf, threads=64)
            assert out == ref, f'PartA output mismatch {qid} {an}'
            prof[qid][an] = {k: pr.get(k, 0) for k in PROF_KEYS}
        print(f'  A prof {qid} done ({time.time()-t0:.0f}s)', flush=True)
    rng = random.Random(2027121)
    all_arms = [('upstream_unmod', m.ORIG_BIN, {})] + arms
    raw = {a: {q: {'wall': [], 'cpu': []} for q, _ in qs} for a, _, _ in all_arms}
    NB = 10
    for blk in range(NB):
        ao = list(all_arms); rng.shuffle(ao)
        for an, binp, env in ao:
            qo = list(qs); rng.shuffle(qo)
            r = r4.run_timed_session_bin(topo, '64c_1sock', 64, p01.E05_CLEAN_DB, binp, env, qo, warmups=1, reps=3)
            for q, _ in qs:
                raw[an][q]['wall'].append(r[q]['wall_med_ms'])
                raw[an][q]['cpu'].append(r[q]['cpu_med_ms'])
        print(f'  A timed block {blk+1}/{NB} ({time.time()-t0:.0f}s)', flush=True)
    summ = {}
    pols = ['native'] + [f'seg{a}' for a in ALPHAS] + ['sparse']
    for q, _ in qs:
        summ[q] = {'abs_med_ms': {a: {'wall': statistics.median(raw[a][q]['wall']), 'cpu': statistics.median(raw[a][q]['cpu'])} for a, _, _ in all_arms}}
        for p in pols:
            summ[q][f'{p}_ON_vs_OFF'] = {
                'cpu': m.paired_bootstrap_ci(raw[f'{p}_ON'][q]['cpu'], raw[f'{p}_OFF'][q]['cpu']),
                'wall': m.paired_bootstrap_ci(raw[f'{p}_ON'][q]['wall'], raw[f'{p}_OFF'][q]['wall'])}
            for mode in ['ON', 'OFF']:
                summ[q][f'{p}_{mode}_vs_native_{mode}'] = {
                    'cpu': m.paired_bootstrap_ci(raw[f'{p}_{mode}'][q]['cpu'], raw[f'native_{mode}'][q]['cpu'])}
            pa = prof[q][f'{p}_ON']
            k = int(q[1:].split('_')[0])
            nb, ent, hits = pa['expr_dict_opt_builds'], pa['expr_dict_opt_entries_eval'], pa['expr_dict_opt_cache_hits']
            summ[q][f'{p}_reuse'] = {
                'expr_builds': nb, 'entries_eval': ent, 'hits': hits,
                'rows_per_evaluated_entry': ((nb + hits) * k / ent) if ent else None,
                'dict_vectors_per_built_segment': (pa['dict_vector_emits'] / pa['segments_built']) if pa['segments_built'] else None,
                'sparse_vectors_per_segment': pa['sparse_copy_vectors'] / 2654.0,
            }
        print(f'  A {q}: ' + ' '.join(f"{p}:{summ[q][f'{p}_ON_vs_OFF']['cpu']['med_ratio']:.3f}/rho_e={summ[q][f'{p}_reuse']['rows_per_evaluated_entry'] or 0:.2f}" for p in pols), flush=True)
    out = {'prof': prof, 'summary': summ, 'raw': raw, 'alphas': ALPHAS, 'ks': KS, 'n_blocks': NB}
    f.write_text(json.dumps(out, indent=2))
    return out

NO_DICT = ['CB_Q00', 'CB_Q01', 'CB_Q02', 'CB_Q03', 'CB_Q04', 'CB_Q06', 'CB_Q07', 'CB_Q08', 'CB_Q09',
           'CB_Q15', 'CB_Q19', 'CB_Q29', 'CB_Q32', 'CB_Q35', 'CB_Q40', 'CB_Q41', 'CB_Q42']

def part_b(topo, t0) -> Dict[str, Any]:
    f = PART_DIR / 'partB_negative_controls.json'
    if f.exists():
        print('=== PART B: resume ===', flush=True)
        return json.loads(f.read_text())
    allq = dict(m.load_cb_queries())
    qs = [(q, allq[q]) for q in NO_DICT]
    arms = list(r4.ARMS_FACTORIAL) + [('upstream_unmod_AA', m.ORIG_BIN, {})]
    # sanity: modified arms produce identical output on these queries
    eq = {}
    for q, sql in qs:
        ref = r4.run_canonical_check(topo, m.CB_DB, m.ORIG_BIN, {}, sql)
        eq[q] = all(r4.run_canonical_check(topo, m.CB_DB, b, e, sql) == ref for _, b, e in arms[1:3])
    rng = random.Random(2027122)
    raw = {a: {q: {'wall': [], 'cpu': []} for q, _ in qs} for a, _, _ in arms}
    NB = 20
    for blk in range(NB):
        ao = list(arms); rng.shuffle(ao)
        for an, binp, env in ao:
            qo = list(qs); rng.shuffle(qo)
            r = r4.run_timed_session_bin(topo, '64c_1sock', 64, m.CB_DB, binp, env, qo, warmups=1, reps=2)
            for q, _ in qs:
                raw[an][q]['wall'].append(r[q]['wall_med_ms'])
                raw[an][q]['cpu'].append(r[q]['cpu_med_ms'])
        print(f'  B timed block {blk+1}/{NB} ({time.time()-t0:.0f}s)', flush=True)
    summ = {}
    for an, _, _ in arms:
        if an == 'upstream_unmod':
            continue
        pq = {}
        pw, pc = [], []
        for q, _ in qs:
            w = m.paired_bootstrap_ci(raw[an][q]['wall'], raw['upstream_unmod'][q]['wall'])
            c = m.paired_bootstrap_ci(raw[an][q]['cpu'], raw['upstream_unmod'][q]['cpu'])
            pq[q] = {'wall': w, 'cpu': c}; pw.append(w['p_raw']); pc.append(c['p_raw'])
        aw, ac = m.bh_fdr(pw), m.bh_fdr(pc)
        for i, (q, _) in enumerate(qs):
            pq[q]['wall']['q_bh'] = aw[i]; pq[q]['cpu']['q_bh'] = ac[i]
        summ[an] = pq
        s = pq['CB_Q06']['wall']
        print(f'  B {an:20s} CB_Q06 W {s["med_ratio"]:.3f} [{s["ci95_lo"]:.3f},{s["ci95_hi"]:.3f}] p={s["p_raw"]:.3f} q={s["q_bh"]:.3f} | BH-sig W: {sum(1 for q,_ in qs if pq[q]["wall"]["q_bh"]<0.05)}/17', flush=True)
    out = {'queries': NO_DICT, 'output_equal_first_two_modified_arms': eq, 'summary_vs_upstream': summ, 'raw': raw, 'n_blocks': NB}
    f.write_text(json.dumps(out, indent=2))
    return out

def perf_session(topo, binp, env, sql, n_exec) -> Dict[str, float]:
    lines = ['SET threads = 64;', '.mode trash']
    for _ in range(n_exec):
        lines.append(sql)
    stdin_txt = '\n'.join(lines) + '\n'
    perf_out = str(LOG_DIR / f'perf_{os.getpid()}_{time.time_ns()}.csv')
    cmd = ['perf', 'stat', '-x,', '-o', perf_out, '-e', 'instructions:u,cycles:u,task-clock'] + \
        m.get_numactl_prefix(topo, '64c_1sock') + [binp, '-readonly', m.CB_DB]
    e = os.environ.copy(); e.update(env)
    p = subprocess.run(cmd, input=stdin_txt, env=e, capture_output=True, text=True)
    if p.returncode != 0:
        raise RuntimeError(p.stderr[:400])
    vals = {}
    for ln in Path(perf_out).read_text().splitlines():
        parts = ln.split(',')
        if len(parts) >= 3 and parts[0] and parts[0][0].isdigit():
            vals[parts[2].split(':')[0]] = float(parts[0])
    return vals

def part_b2(topo, t0) -> Dict[str, Any]:
    f = PART_DIR / 'partB2_perf_q06.json'
    if f.exists():
        print('=== PART B2: resume ===', flush=True)
        return json.loads(f.read_text())
    sql = dict(m.load_cb_queries())['CB_Q06']
    arms = list(r4.ARMS_FACTORIAL) + [('upstream_unmod_AA', m.ORIG_BIN, {})]
    rng = random.Random(2027123)
    res = {a: [] for a, _, _ in arms}
    for rep in range(5):
        ao = list(arms); rng.shuffle(ao)
        for an, binp, env in ao:
            full = perf_session(topo, binp, env, sql, 32)
            base = perf_session(topo, binp, env, 'SELECT 1;', 1)
            res[an].append({'full': full, 'startup': base,
                            'instr_per_exec': (full.get('instructions', 0) - base.get('instructions', 0)) / 32.0,
                            'cycles_per_exec': (full.get('cycles', 0) - base.get('cycles', 0)) / 32.0,
                            'task_clock_ms_per_exec': (full.get('task-clock', 0) - base.get('task-clock', 0)) / 32.0})
        print(f'  B2 rep {rep+1}/5 ({time.time()-t0:.0f}s)', flush=True)
    summ = {a: {k: statistics.median([r[k] for r in v]) for k in ['instr_per_exec', 'cycles_per_exec', 'task_clock_ms_per_exec']} for a, v in res.items()}
    for a, s in summ.items():
        print(f'  B2 {a:20s} instr/exec={s["instr_per_exec"]/1e6:8.2f}M cycles/exec={s["cycles_per_exec"]/1e6:8.2f}M task-clock/exec={s["task_clock_ms_per_exec"]:.2f}ms', flush=True)
    out = {'per_arm': res, 'summary': summ}
    f.write_text(json.dumps(out, indent=2))
    return out

def main():
    t0 = time.time()
    topo = ca.discover_topology()
    res = {'timestamp': time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime())}
    res['partA_reuse_window'] = part_a(topo, t0)
    res['partB_negative_controls'] = part_b(topo, t0)
    res['partB2_perf_q06'] = part_b2(topo, t0)
    res['elapsed_s'] = time.time() - t0
    OUT_PATH.write_text(json.dumps(res, indent=2))
    print(f'REV5_DUCKDB_DONE {time.time()-t0:.0f}s', flush=True)

if __name__ == '__main__':
    main()
