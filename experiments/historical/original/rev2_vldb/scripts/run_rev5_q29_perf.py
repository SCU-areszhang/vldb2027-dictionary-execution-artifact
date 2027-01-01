#!/usr/bin/env python3
"""Rev5 Part B3: Hardware-counter attribution on CB_Q29 (90 scalar projections, 0 DICT_FSST segments).

Tests whether the +4-8% patched-vs-upstream delta on CB_Q29 comes from the Rev4 instrumentation hook at
the top of ExecuteFunctionState::TryExecuteDictionaryExpression (GetRev2Config().disable_expr_dict_opt,
invoked ~4.35M times per CB_Q29 execution across 89 binary '+' expressions x ~48,828 chunks), rather
than from any dictionary scan policy (patched_native vs seg_select_only vs sparse_select_only).
"""
import json, os, random, statistics, subprocess, sys, time
from pathlib import Path

sys.path.insert(0, '/root/phase0_memsnap/vldb_paper/rev2_vldb/scripts')
import run_p0_2_standard_counterfactual as m
import run_rev5_duckdb as r5
sys.path.insert(0, '/root/phase0_memsnap/vldb_paper/full_v1/scripts')
import common_affinity as ca

REV2 = Path('/root/phase0_memsnap/vldb_paper/rev2_vldb')
OUT_PATH = REV2 / 'reports/rev5_q29_perf.json'

def main():
    t0 = time.time()
    topo = ca.discover_topology()
    sql = dict(m.load_cb_queries())['CB_Q29']
    base_env = {'REV2_FEW_ROWS_CUTOFF': '32'}
    arms = [
        ('upstream_unmod',     m.ORIG_BIN, {}),
        ('upstream_unmod_AA',  m.ORIG_BIN, {}),
        ('patched_native',     m.REL_BIN,  dict(base_env, REV2_POLICY='native')),
        ('seg_select_only',    m.REL_BIN,  dict(base_env, REV2_POLICY='segment_aware', REV2_SEG_ALPHA='1.0', REV2_FILTER_NATIVE='1')),
        ('sparse_select_only', m.REL_BIN,  dict(base_env, REV2_POLICY='always_sparse', REV2_FILTER_NATIVE='1')),
    ]
    # Also check if initial pre-Rev4 patched binary exists anywhere in builds/
    for cand in sorted((REV2 / 'builds').glob('**/duckdb*')):
        if cand.is_file() and os.access(cand, os.X_OK) and str(cand) not in (m.ORIG_BIN, m.REL_BIN, m.PROF_BIN) and 'asan' not in str(cand) and 'tsan' not in str(cand):
            arms.append((f'alt_{cand.parent.name}_{cand.name}', str(cand), dict(base_env, REV2_POLICY='native')))
    rng = random.Random(2027129)
    N_EXEC = 20
    res = {a: [] for a, _, _ in arms}
    for rep in range(5):
        ao = list(arms); rng.shuffle(ao)
        for an, binp, env in ao:
            full = r5.perf_session(topo, binp, env, sql, N_EXEC)
            base = r5.perf_session(topo, binp, env, 'SELECT 1;', 1)
            res[an].append({
                'instr_per_exec': (full.get('instructions', 0) - base.get('instructions', 0)) / float(N_EXEC),
                'cycles_per_exec': (full.get('cycles', 0) - base.get('cycles', 0)) / float(N_EXEC),
                'task_clock_ms_per_exec': (full.get('task-clock', 0) - base.get('task-clock', 0)) / float(N_EXEC),
            })
        print(f'  Q29 perf rep {rep+1}/5 ({time.time()-t0:.1f}s)', flush=True)
    summ = {a: {k: statistics.median([r[k] for r in v]) for k in ['instr_per_exec', 'cycles_per_exec', 'task_clock_ms_per_exec']} for a, v in res.items()}
    for a, s in summ.items():
        print(f'  {a:22s}: instr={s["instr_per_exec"]/1e6:8.2f}M  cycles={s["cycles_per_exec"]/1e6:8.2f}M  task-clock={s["task_clock_ms_per_exec"]:.2f}ms', flush=True)
    out = {'n_exec_per_session': N_EXEC, 'n_reps': 5, 'per_arm': res, 'summary': summ, 'elapsed_s': time.time() - t0}
    OUT_PATH.write_text(json.dumps(out, indent=2))
    print('REV5_Q29_PERF_DONE', flush=True)

if __name__ == '__main__':
    main()
