#!/usr/bin/env python3
"""P0-1: DuckDB Dual-Threshold Independent Ablation & Micro-Stage Decomposition.
Strictly serialized exclusive execution with numactl pinning and N=10 randomized launch blocks.
"""
import csv
import json
import math
import os
import random
import re
import statistics
import subprocess
import sys
import time
from pathlib import Path
from typing import Any, Dict, List, Tuple

sys.path.insert(0, '/root/phase0_memsnap/vldb_paper/full_v1/scripts')
import common_affinity as ca

REV2 = Path('/root/phase0_memsnap/vldb_paper/rev2_vldb')
ORIG_BIN = '/root/phase0_memsnap/vldb_paper/full_v1/builds/duckdb_bdceff3c_rel/duckdb'
REL_BIN = str(REV2 / 'builds/duckdb_rev2_rel/duckdb')
PROF_BIN = str(REV2 / 'builds/duckdb_rev2_prof/duckdb')
E05_CTRL_DB = '/dev/shm/vldb_paper/full_v1/e05_ctrl.duckdb'
E05_CLEAN_DB = '/dev/shm/vldb_paper/rev2_vldb/e05_clean_sweep.duckdb'

LOG_DIR = REV2 / 'logs/p0_1'
REP_DIR = REV2 / 'reports'
LOG_DIR.mkdir(parents=True, exist_ok=True)
REP_DIR.mkdir(parents=True, exist_ok=True)

TIMER_RE = re.compile(r'Run Time \(s\):\s+real\s+([0-9.]+)\s+user\s+([0-9.]+)\s+sys\s+([0-9.]+)')

ARMS = [
    ('native',        {'REV2_POLICY': 'native',        'REV2_FEW_ROWS_CUTOFF': '32'}),
    ('sp32_few0',     {'REV2_POLICY': 'cutoff',        'REV2_SPARSE_CUTOFF': '32', 'REV2_FEW_ROWS_CUTOFF': '0'}),
    ('sp32_fewInf',   {'REV2_POLICY': 'cutoff',        'REV2_SPARSE_CUTOFF': '32', 'REV2_FEW_ROWS_CUTOFF': '2049'}),
    ('spInf_few32',   {'REV2_POLICY': 'always_sparse', 'REV2_FEW_ROWS_CUTOFF': '32'}),
    ('spInf_few0',    {'REV2_POLICY': 'always_sparse', 'REV2_FEW_ROWS_CUTOFF': '0'}),
    ('spInf_fewInf',  {'REV2_POLICY': 'always_sparse', 'REV2_FEW_ROWS_CUTOFF': '2049'}),
    ('sp0_few32',     {'REV2_POLICY': 'always_build',  'REV2_FEW_ROWS_CUTOFF': '32'}),
]

SWEEP_ARMS = [
    ('native',      {'REV2_POLICY': 'native',        'REV2_FEW_ROWS_CUTOFF': '32'}),
    ('sp32_few0',   {'REV2_POLICY': 'cutoff',        'REV2_SPARSE_CUTOFF': '32', 'REV2_FEW_ROWS_CUTOFF': '0'}),
    ('spInf_few32', {'REV2_POLICY': 'always_sparse', 'REV2_FEW_ROWS_CUTOFF': '32'}),
    ('spInf_few0',  {'REV2_POLICY': 'always_sparse', 'REV2_FEW_ROWS_CUTOFF': '0'}),
    ('spInf_fewInf',{'REV2_POLICY': 'always_sparse', 'REV2_FEW_ROWS_CUTOFF': '2049'}),
]

def build_e05_ctrl_sql(pred_col: str, cons: str) -> str:
    if cons == 'Substr':
        return f'SELECT count(*), sum(ascii(substr(s, 40, 1)) + ascii(substr(s, 120, 1))) FROM e05_sparse_eligible WHERE {pred_col} = 1;'
    if cons == 'ForceFlat':
        return f"SELECT count(*), sum(length(s || '_x')) FROM e05_sparse_eligible WHERE {pred_col} = 1;"
    if cons == 'MinMax':
        return f'SELECT count(*), min(s), max(s) FROM e05_sparse_eligible WHERE {pred_col} = 1;'
    if cons == 'GroupBy':
        return f'SELECT count(*), sum(c) FROM (SELECT s, count(*) AS c FROM e05_sparse_eligible WHERE {pred_col} = 1 GROUP BY s);'
    if cons == 'SelectorOnly':
        return f'SELECT count(*), sum(id) FROM e05_sparse_eligible WHERE {pred_col} = 1;'
    raise ValueError(cons)

def build_clean_sql(k: int, cons: str) -> str:
    if cons == 'Substr':
        return f'SELECT count(*), sum(ascii(substr(s, 40, 1)) + ascii(substr(s, 110, 1))) FROM e05_clean WHERE vec_rank < {k};'
    if cons == 'GroupBy':
        return f'SELECT count(*), sum(c) FROM (SELECT s, count(*) AS c FROM e05_clean WHERE vec_rank < {k} GROUP BY s);'
    raise ValueError(cons)

def run_duckdb_session(topo, aff_mode: str, threads: int, bin_path: str, db_path: str,
                       extra_env: Dict[str, str], queries: List[Tuple[str, str]],
                       warmups: int = 2, reps: int = 5) -> Dict[str, Dict[str, Any]]:
    script_lines = [
        f'SET threads = {threads};',
        '.mode trash',
        '.timer on 6',
    ]
    for qid, sql in queries:
        for w in range(warmups):
            script_lines.append(f'.print __TAG__ {qid} warmup {w}')
            script_lines.append(sql)
        for r in range(reps):
            script_lines.append(f'.print __TAG__ {qid} rep {r}')
            script_lines.append(sql)
    stdin_text = '\n'.join(script_lines) + '\n'

    numactl_cmd = ca.build_numactl_cmd(aff_mode, topo)[0] if isinstance(ca.build_numactl_cmd(aff_mode, topo), tuple) else ca.build_numactl_cmd(aff_mode, topo)
    cmd = numactl_cmd + [bin_path, '-readonly', db_path]
    env = os.environ.copy()
    env.update(extra_env)
    p = subprocess.run(cmd, input=stdin_text, env=env, capture_output=True, text=True, check=True)

    cur_qid, cur_phase = None, None
    out: Dict[str, Dict[str, List[float]]] = {qid: {'wall_ms': [], 'cpu_ms': []} for qid, _ in queries}
    for line in p.stdout.splitlines():
        if line.startswith('__TAG__ '):
            parts = line.split()
            cur_qid, cur_phase = parts[1], parts[2]
            continue
        m = TIMER_RE.search(line)
        if m and cur_qid and cur_phase == 'rep':
            w_ms = float(m.group(1)) * 1000.0
            c_ms = (float(m.group(2)) + float(m.group(3))) * 1000.0
            out[cur_qid]['wall_ms'].append(w_ms)
            out[cur_qid]['cpu_ms'].append(c_ms)
    res = {}
    for qid, _ in queries:
        ws = out[qid]['wall_ms']
        cs = out[qid]['cpu_ms']
        assert len(ws) == reps, f'Expected {reps} reps for {qid}, got {len(ws)}; stderr={p.stderr[:300]}'
        res[qid] = {
            'wall_med_ms': statistics.median(ws),
            'cpu_med_ms': statistics.median(cs),
            'wall_reps_ms': ws,
            'cpu_reps_ms': cs,
        }
    return res

def run_prof_single(topo, aff_mode: str, threads: int, db_path: str, extra_env: Dict[str, str], sql: str, out_json: str) -> Dict[str, Any]:
    numactl_cmd = ca.build_numactl_cmd(aff_mode, topo)[0] if isinstance(ca.build_numactl_cmd(aff_mode, topo), tuple) else ca.build_numactl_cmd(aff_mode, topo)
    cmd = numactl_cmd + [PROF_BIN, '-readonly', db_path, '-c', f'SET threads={threads}; {sql}']
    env = os.environ.copy()
    env.update(extra_env)
    env['REV2_PROF_OUT'] = out_json
    subprocess.run(cmd, env=env, capture_output=True, text=True, check=True)
    with open(out_json) as f:
        return json.load(f)

def bootstrap_ratio_ci(num_vals: List[float], den_vals: List[float], seed: int = 2027) -> Dict[str, Any]:
    assert len(num_vals) == len(den_vals)
    n = len(num_vals)
    ratios = [a / b for a, b in zip(num_vals, den_vals)]
    med = statistics.median(ratios)
    rng = random.Random(seed)
    boots = []
    for _ in range(10000):
        samp = [ratios[rng.randrange(n)] for _ in range(n)]
        boots.append(statistics.median(samp))
    boots.sort()
    lo = boots[int(0.025 * len(boots))]
    hi = boots[int(0.975 * len(boots))]
    return {
        'n': n,
        'med_ratio': med,
        'ci95_lo': lo,
        'ci95_hi': hi,
        'num_med': statistics.median(num_vals),
        'den_med': statistics.median(den_vals),
        'per_block_ratios': ratios,
    }

def main():
    t0 = time.time()
    topo = ca.discover_topology()
    print('Topology OK:', ca.build_numactl_cmd('64c_1sock', topo))

    # Verify native parity vs untouched full_v1 duckdb_bdceff3c_rel
    print('=== Step 0: Native vs Original Release Parity Check (N=5, 64c_1sock) ===')
    parity_q = [
        ('pair_32_32_Substr', build_e05_ctrl_sql('sel_pair_32_32', 'Substr')),
        ('pair_31_33_Substr', build_e05_ctrl_sql('sel_pair_31_33', 'Substr')),
    ]
    orig_w, rel_w, orig_c, rel_c = {q[0]: [] for q in parity_q}, {q[0]: [] for q in parity_q}, {q[0]: [] for q in parity_q}, {q[0]: [] for q in parity_q}
    rng = random.Random(42)
    for b in range(5):
        order = [('orig', ORIG_BIN, {}), ('rel', REL_BIN, {'REV2_POLICY': 'native', 'REV2_FEW_ROWS_CUTOFF': '32'})]
        rng.shuffle(order)
        for tag, bpath, benv in order:
            qs = list(parity_q)
            rng.shuffle(qs)
            r = run_duckdb_session(topo, '64c_1sock', 64, bpath, E05_CTRL_DB, benv, qs, warmups=2, reps=5)
            for qid, _ in parity_q:
                (orig_w if tag == 'orig' else rel_w)[qid].append(r[qid]['wall_med_ms'])
                (orig_c if tag == 'orig' else rel_c)[qid].append(r[qid]['cpu_med_ms'])
    parity_summary = {}
    for qid, _ in parity_q:
        pw = bootstrap_ratio_ci(rel_w[qid], orig_w[qid])
        pc = bootstrap_ratio_ci(rel_c[qid], orig_c[qid])
        parity_summary[qid] = {'wall': pw, 'cpu': pc}
        print(f'  PARITY {qid}: rel/orig wall={pw["med_ratio"]:.4f}x [{pw["ci95_lo"]:.4f}, {pw["ci95_hi"]:.4f}] cpu={pc["med_ratio"]:.4f}x [{pc["ci95_lo"]:.4f}, {pc["ci95_hi"]:.4f}]')

    # === Part A: Exact 2D Orthogonal Ablation on e05_ctrl (pair_32_32 vs pair_31_33), N=10 ===
    print('=== Part A: Exact 2D Dual-Threshold Ablation on e05_ctrl (N=10, 64c_1sock & 8c_l3_0) ===')
    N_BLOCKS = 10
    consumers = ['Substr', 'ForceFlat', 'MinMax', 'GroupBy', 'SelectorOnly']
    pair_queries = []
    for pcol, ptag in [('sel_pair_32_32', 'p32_32'), ('sel_pair_31_33', 'p31_33')]:
        for c in consumers:
            pair_queries.append((f'{ptag}__{c}', build_e05_ctrl_sql(pcol, c)))

    partA_raw: Dict[str, Dict[str, Dict[str, List[float]]]] = {}
    for aff_mode, threads in [('64c_1sock', 64), ('8c_l3_0', 8)]:
        partA_raw[aff_mode] = {arm: {qid: {'wall': [], 'cpu': []} for qid, _ in pair_queries} for arm, _ in ARMS}
        for blk in range(N_BLOCKS):
            arm_order = list(ARMS)
            rng.shuffle(arm_order)
            for arm_name, arm_env in arm_order:
                q_order = list(pair_queries)
                rng.shuffle(q_order)
                r = run_duckdb_session(topo, aff_mode, threads, REL_BIN, E05_CTRL_DB, arm_env, q_order, warmups=2, reps=5)
                for qid, _ in pair_queries:
                    partA_raw[aff_mode][arm_name][qid]['wall'].append(r[qid]['wall_med_ms'])
                    partA_raw[aff_mode][arm_name][qid]['cpu'].append(r[qid]['cpu_med_ms'])
            print(f'  Part A [{aff_mode}] block {blk+1}/{N_BLOCKS} done ({time.time()-t0:.1f}s)')

    # Summarize Part A paired ratios: (31,33)/(32,32) within each arm, AND cross-arm contrasts on identical RIDs!
    partA_summary: Dict[str, Any] = {}
    for aff_mode in ['64c_1sock', '8c_l3_0']:
        partA_summary[aff_mode] = {'pair_ratios': {}, 'cross_arm_same_rid': {}, 'abs_medians': {}}
        for arm_name, _ in ARMS:
            partA_summary[aff_mode]['pair_ratios'][arm_name] = {}
            partA_summary[aff_mode]['abs_medians'][arm_name] = {}
            for c in consumers:
                w32 = partA_raw[aff_mode][arm_name][f'p32_32__{c}']['wall']
                w31 = partA_raw[aff_mode][arm_name][f'p31_33__{c}']['wall']
                c32 = partA_raw[aff_mode][arm_name][f'p32_32__{c}']['cpu']
                c31 = partA_raw[aff_mode][arm_name][f'p31_33__{c}']['cpu']
                partA_summary[aff_mode]['pair_ratios'][arm_name][c] = {
                    'wall': bootstrap_ratio_ci(w31, w32),
                    'cpu': bootstrap_ratio_ci(c31, c32),
                }
                partA_summary[aff_mode]['abs_medians'][arm_name][c] = {
                    'p32_32_wall_ms': statistics.median(w32),
                    'p31_33_wall_ms': statistics.median(w31),
                    'p32_32_cpu_ms': statistics.median(c32),
                    'p31_33_cpu_ms': statistics.median(c31),
                }
        # Same-RID contrasts on p31_33 (isolating pure EnsureDictionary vs pure few_rows on identical RIDs!)
        for ptag in ['p32_32', 'p31_33']:
            partA_summary[aff_mode]['cross_arm_same_rid'][ptag] = {}
            for num_arm, den_arm, label in [
                ('native', 'spInf_few32', 'pure_ensure_dict_at_few32'),
                ('sp32_few0', 'spInf_few0', 'pure_ensure_dict_at_few0'),
                ('spInf_few32', 'spInf_few0', 'pure_few_rows_31_effect'),
                ('spInf_fewInf', 'spInf_few0', 'full_few_rows_lazy_vs_eager'),
                ('native', 'spInf_few0', 'combined_native_vs_no_cliff'),
            ]:
                partA_summary[aff_mode]['cross_arm_same_rid'][ptag][label] = {}
                for c in ['Substr', 'ForceFlat', 'MinMax', 'GroupBy']:
                    partA_summary[aff_mode]['cross_arm_same_rid'][ptag][label][c] = {
                        'wall': bootstrap_ratio_ci(partA_raw[aff_mode][num_arm][f'{ptag}__{c}']['wall'],
                                                   partA_raw[aff_mode][den_arm][f'{ptag}__{c}']['wall']),
                        'cpu': bootstrap_ratio_ci(partA_raw[aff_mode][num_arm][f'{ptag}__{c}']['cpu'],
                                                  partA_raw[aff_mode][den_arm][f'{ptag}__{c}']['cpu']),
                    }

    # === Part B: De-Confounded Clean Sweep (k in {16,30,31,32,33,34,48,64}), N=10 ===
    print('=== Part B: De-Confounded Sweep on e05_clean_sweep.duckdb (N=10, 64c_1sock & 8c_l3_0) ===')
    k_vals = [16, 30, 31, 32, 33, 34, 48, 64]
    sweep_queries = []
    for k in k_vals:
        for c in ['Substr', 'GroupBy']:
            sweep_queries.append((f'k{k}__{c}', build_clean_sql(k, c)))

    partB_raw: Dict[str, Any] = {}
    for aff_mode, threads in [('64c_1sock', 64), ('8c_l3_0', 8)]:
        partB_raw[aff_mode] = {arm: {qid: {'wall': [], 'cpu': []} for qid, _ in sweep_queries} for arm, _ in SWEEP_ARMS}
        for blk in range(N_BLOCKS):
            arm_order = list(SWEEP_ARMS)
            rng.shuffle(arm_order)
            for arm_name, arm_env in arm_order:
                q_order = list(sweep_queries)
                rng.shuffle(q_order)
                r = run_duckdb_session(topo, aff_mode, threads, REL_BIN, E05_CLEAN_DB, arm_env, q_order, warmups=2, reps=5)
                for qid, _ in sweep_queries:
                    partB_raw[aff_mode][arm_name][qid]['wall'].append(r[qid]['wall_med_ms'])
                    partB_raw[aff_mode][arm_name][qid]['cpu'].append(r[qid]['cpu_med_ms'])
            print(f'  Part B [{aff_mode}] block {blk+1}/{N_BLOCKS} done ({time.time()-t0:.1f}s)')

    partB_summary: Dict[str, Any] = {}
    for aff_mode in ['64c_1sock', '8c_l3_0']:
        partB_summary[aff_mode] = {'medians': {}, 'transitions': {}}
        for arm_name, _ in SWEEP_ARMS:
            partB_summary[aff_mode]['medians'][arm_name] = {}
            partB_summary[aff_mode]['transitions'][arm_name] = {}
            for c in ['Substr', 'GroupBy']:
                partB_summary[aff_mode]['medians'][arm_name][c] = {
                    str(k): {
                        'wall_med_ms': statistics.median(partB_raw[aff_mode][arm_name][f'k{k}__{c}']['wall']),
                        'cpu_med_ms': statistics.median(partB_raw[aff_mode][arm_name][f'k{k}__{c}']['cpu']),
                    } for k in k_vals
                }
                partB_summary[aff_mode]['transitions'][arm_name][c] = {
                    '31_to_32': {
                        'wall': bootstrap_ratio_ci(partB_raw[aff_mode][arm_name][f'k32__{c}']['wall'],
                                                   partB_raw[aff_mode][arm_name][f'k31__{c}']['wall']),
                        'cpu': bootstrap_ratio_ci(partB_raw[aff_mode][arm_name][f'k32__{c}']['cpu'],
                                                  partB_raw[aff_mode][arm_name][f'k31__{c}']['cpu']),
                    },
                    '32_to_33': {
                        'wall': bootstrap_ratio_ci(partB_raw[aff_mode][arm_name][f'k33__{c}']['wall'],
                                                   partB_raw[aff_mode][arm_name][f'k32__{c}']['wall']),
                        'cpu': bootstrap_ratio_ci(partB_raw[aff_mode][arm_name][f'k33__{c}']['cpu'],
                                                  partB_raw[aff_mode][arm_name][f'k32__{c}']['cpu']),
                    },
                }

    # === Part C: Micro-Stage Nanosecond Breakdown & A_prep (Non-Timed PROF) ===
    print('=== Part C: Micro-Stage Profiling (Non-Timed duckdb_rev2_prof, 8c_l3_0 & 64c_1sock) ===')
    prof_results: Dict[str, Any] = {'e05_ctrl_pairs': {}, 'e05_clean_sweep': {}, 'legacy_thr_31_32_33': {}}
    for pcol, ptag in [('sel_pair_32_32', 'p32_32'), ('sel_pair_31_33', 'p31_33')]:
        prof_results['e05_ctrl_pairs'][ptag] = {}
        for arm_name, arm_env in ARMS:
            pf = str(LOG_DIR / f'prof_ctrl_{ptag}_{arm_name}.json')
            prof_results['e05_ctrl_pairs'][ptag][arm_name] = run_prof_single(
                topo, '8c_l3_0', 8, E05_CTRL_DB, arm_env, build_e05_ctrl_sql(pcol, 'Substr'), pf)
    for k in [30, 31, 32, 33, 34]:
        prof_results['e05_clean_sweep'][f'k{k}'] = {}
        for arm_name, arm_env in SWEEP_ARMS:
            pf = str(LOG_DIR / f'prof_clean_k{k}_{arm_name}.json')
            prof_results['e05_clean_sweep'][f'k{k}'][arm_name] = run_prof_single(
                topo, '8c_l3_0', 8, E05_CLEAN_DB, arm_env, build_clean_sql(k, 'Substr'), pf)
    # Also profile legacy sel_thr_31/32/33 on e05_ctrl to close the 3.03x GroupBy explanation cleanly
    for k in [31, 32, 33]:
        pf = str(LOG_DIR / f'prof_legacy_thr_{k}.json')
        prof_results['legacy_thr_31_32_33'][f'thr_{k}'] = run_prof_single(
            topo, '8c_l3_0', 8, E05_CTRL_DB, {'REV2_POLICY': 'native', 'REV2_FEW_ROWS_CUTOFF': '32'},
            build_e05_ctrl_sql(f'sel_thr_{k}', 'Substr'), pf)
        # Check exact GroupBy NDV on legacy sel_thr_31/32/33
        out_ndv = subprocess.run(
            [REL_BIN, '-readonly', '-csv', '-noheader', E05_CTRL_DB, '-c',
             f'SELECT count(*), count(DISTINCT s) FROM e05_sparse_eligible WHERE sel_thr_{k} = 1;'],
            capture_output=True, text=True, check=True).stdout.strip()
        prof_results['legacy_thr_31_32_33'][f'thr_{k}_rows_ndv'] = out_ndv

    full_out = {
        'elapsed_s': time.time() - t0,
        'parity_vs_orig': parity_summary,
        'partA_summary': partA_summary,
        'partA_raw': partA_raw,
        'partB_summary': partB_summary,
        'partB_raw': partB_raw,
        'partC_prof': prof_results,
    }
    out_path = REP_DIR / 'p0_1_dual_ablation_summary.json'
    with open(out_path, 'w') as f:
        json.dump(full_out, f, indent=2)

    print(f'=== P0-1 COMPLETE in {time.time()-t0:.1f}s -> {out_path} ===')
    print('\n--- KEY HEADLINE TABLE: Part A (64c_1sock, Substr, p31_33 / p32_32) ---')
    for arm_name, _ in ARMS:
        r = partA_summary['64c_1sock']['pair_ratios'][arm_name]['Substr']
        ab = partA_summary['64c_1sock']['abs_medians'][arm_name]['Substr']
        print(f"  {arm_name:14s}: Wall={r['wall']['med_ratio']:.3f}x [{r['wall']['ci95_lo']:.3f},{r['wall']['ci95_hi']:.3f}] ({ab['p32_32_wall_ms']:.2f}->{ab['p31_33_wall_ms']:.2f}ms) | CPU={r['cpu']['med_ratio']:.3f}x [{r['cpu']['ci95_lo']:.3f},{r['cpu']['ci95_hi']:.3f}] ({ab['p32_32_cpu_ms']:.1f}->{ab['p31_33_cpu_ms']:.1f}ms)")

    print('\n--- KEY HEADLINE TABLE: Part A Same-RID Decomposition on p31_33 (64c_1sock, Substr) ---')
    for lbl, d in partA_summary['64c_1sock']['cross_arm_same_rid']['p31_33'].items():
        r = d['Substr']
        print(f"  {lbl:30s}: Wall={r['wall']['med_ratio']:.3f}x [{r['wall']['ci95_lo']:.3f},{r['wall']['ci95_hi']:.3f}] | CPU={r['cpu']['med_ratio']:.3f}x [{r['cpu']['ci95_lo']:.3f},{r['cpu']['ci95_hi']:.3f}]")

    print('\n--- KEY HEADLINE TABLE: Part B Clean Sweep Transitions (64c_1sock) ---')
    for arm_name, _ in SWEEP_ARMS:
        for c in ['Substr', 'GroupBy']:
            t31 = partB_summary['64c_1sock']['transitions'][arm_name][c]['31_to_32']
            t32 = partB_summary['64c_1sock']['transitions'][arm_name][c]['32_to_33']
            print(f"  {arm_name:14s} {c:8s}: 31->32 CPU={t31['cpu']['med_ratio']:.3f}x (W={t31['wall']['med_ratio']:.3f}x) | 32->33 CPU={t32['cpu']['med_ratio']:.3f}x (W={t32['wall']['med_ratio']:.3f}x)")

    print('\n--- KEY MICRO-STAGE BREAKDOWN (Part C, 8c_l3_0, e05_clean_sweep k=31,32,33 native vs sp32_few0) ---')
    for k in [31, 32, 33]:
        for arm in ['native', 'sp32_few0', 'spInf_few32', 'spInf_few0']:
            d = prof_results['e05_clean_sweep'][f'k{k}'][arm]
            print(f"  k={k} {arm:12s}: builds={d['segments_built']:4d} restarts={d['offset_restarts']:7d} grp_unpk={d['length_group_unpacks']:8d} | ns(ms): selvec={d['ns_selvec_unpack']/1e6:5.1f} len={d['ns_load_lengths']/1e6:5.1f} pfx={d['ns_offset_prefix']/1e6:5.1f} lazy={d['ns_offset_lazy']/1e6:5.1f} spFSST={d['ns_sparse_fsst']/1e6:5.1f} ensTot={d['ns_ensure_total']/1e6:6.1f} (ensFSST={d['ns_ensure_fsst']/1e6:6.1f}) A_prep={d['a_prep_global']:.2f}")

if __name__ == '__main__':
    main()
