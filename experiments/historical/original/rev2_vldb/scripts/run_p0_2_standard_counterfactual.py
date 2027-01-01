#!/usr/bin/env python3
"""P0-2 & P1-4: Standard-Workload A_prep Census & 4-Arm Counterfactual Evaluation.
Covers ALL 178 unmodified queries: IMDb/JOB (113), ClickBench (43), TPC-H SF30 (22).
Phase 1: Canonical output equivalence + per-query duckdb_rev2_prof A_prep & build-site census.
Phase 2: Strictly serialized exclusive timed counterfactual benchmark (Native, Always Sparse,
         Always Build, Segment-Aware alpha=1.0) at 64c_1sock + N=10 deep dive with sensitivity arms.
"""
import glob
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

IMDB_DB = '/dev/shm/vldb_paper/rev2_vldb/imdb_v69.duckdb'
CB_DB = '/dev/shm/vldb_paper/rev2_vldb/clickbench_v69.duckdb'
TPCH_DB = '/dev/shm/vldb_paper/full_v1/tpch_sf30_v69.duckdb'

JOB_DIR = '/root/phase0_memsnap/vldb_paper/full_v1/data/b3/join-order-benchmark'
CB_SQL_FILE = '/root/phase0_memsnap/vldb_paper/full_v1/data/b3/ClickBench/duckdb/queries.sql'

LOG_DIR = REV2 / 'logs/p0_2'
REP_DIR = REV2 / 'reports'
LOG_DIR.mkdir(parents=True, exist_ok=True)
REP_DIR.mkdir(parents=True, exist_ok=True)

TIMER_RE = re.compile(r'Run Time \(s\):\s+real\s+([0-9.]+)\s+user\s+([0-9.]+)\s+sys\s+([0-9.]+)')

PRIMARY_ARMS = [
    ('native',          {'REV2_POLICY': 'native',        'REV2_FEW_ROWS_CUTOFF': '32'}),
    ('always_sparse',   {'REV2_POLICY': 'always_sparse', 'REV2_FEW_ROWS_CUTOFF': '32'}),
    ('always_build',    {'REV2_POLICY': 'always_build',  'REV2_FEW_ROWS_CUTOFF': '32'}),
    ('segment_aware_1', {'REV2_POLICY': 'segment_aware', 'REV2_SEG_ALPHA': '1.0', 'REV2_FEW_ROWS_CUTOFF': '32'}),
]

SENS_ARMS = PRIMARY_ARMS + [
    ('segment_aware_05', {'REV2_POLICY': 'segment_aware', 'REV2_SEG_ALPHA': '0.5', 'REV2_FEW_ROWS_CUTOFF': '32'}),
    ('cutoff_128',       {'REV2_POLICY': 'cutoff',        'REV2_SPARSE_CUTOFF': '128', 'REV2_FEW_ROWS_CUTOFF': '32'}),
]

def load_job_queries() -> List[Tuple[str, str]]:
    import run_b3_e06_e08 as b3
    qs = b3.load_job_113_queries()
    assert len(qs) == 113, f'Expected 113 JOB queries, got {len(qs)}'
    return [(qid, sql.rstrip(';') + ';') for qid, sql in qs]

def load_cb_queries() -> List[Tuple[str, str]]:
    lines = [ln.strip() for ln in Path(CB_SQL_FILE).read_text().splitlines() if ln.strip() and not ln.strip().startswith('--')]
    out = [(f'CB_Q{i:02d}', ln.rstrip(';') + ';') for i, ln in enumerate(lines)]
    assert len(out) == 43, f'Expected 43 CB queries, got {len(out)}'
    return out

def load_tpch_queries() -> List[Tuple[str, str]]:
    p = subprocess.run([REL_BIN, ':memory:', '-csv', '-noheader', '-c', 'SELECT query_nr, query FROM tpch_queries() ORDER BY query_nr;'],
                       capture_output=True, text=True, check=True)
    # Use json output to safely handle embedded commas/newlines
    p = subprocess.run([REL_BIN, ':memory:', '-json', '-c', 'SELECT query_nr, query FROM tpch_queries() ORDER BY query_nr;'],
                       capture_output=True, text=True, check=True)
    rows = json.loads(p.stdout)
    out = [(f'TPCH_Q{int(r["query_nr"]):02d}', r['query'].strip().rstrip(';') + ';') for r in rows]
    assert len(out) == 22, f'Expected 22 TPC-H queries, got {len(out)}'
    return out

def get_numactl_prefix(topo, aff_mode: str) -> List[str]:
    ret = ca.build_numactl_cmd(aff_mode, topo)
    return ret[0] if isinstance(ret, tuple) else ret

def run_timed_session(topo, aff_mode: str, threads: int, db_path: str, arm_env: Dict[str, str],
                      queries: List[Tuple[str, str]], warmups: int, reps: int) -> Dict[str, Dict[str, Any]]:
    lines = [f'SET threads = {threads};', '.mode trash', '.timer on 6']
    for qid, sql in queries:
        for w in range(warmups):
            lines.append(f'.print __TAG__ {qid} w {w}')
            lines.append(sql)
        for r in range(reps):
            lines.append(f'.print __TAG__ {qid} r {r}')
            lines.append(sql)
    stdin_txt = '\n'.join(lines) + '\n'
    cmd = get_numactl_prefix(topo, aff_mode) + [REL_BIN, '-readonly', db_path]
    env = os.environ.copy()
    env.update(arm_env)
    p = subprocess.run(cmd, input=stdin_txt, env=env, capture_output=True, text=True)
    if p.returncode != 0:
        raise RuntimeError(f"run_prof_one failed rc={p.returncode}: stderr={p.stderr[:500]}")
    cur_q, cur_ph = None, None
    data = {qid: {'w': [], 'c': []} for qid, _ in queries}
    for ln in p.stdout.splitlines():
        if ln.startswith('__TAG__ '):
            parts = ln.split()
            cur_q, cur_ph = parts[1], parts[2]
            continue
        m = TIMER_RE.search(ln)
        if m and cur_q and cur_ph == 'r':
            data[cur_q]['w'].append(float(m.group(1)) * 1000.0)
            data[cur_q]['c'].append((float(m.group(2)) + float(m.group(3))) * 1000.0)
    res = {}
    for qid, _ in queries:
        ws, cs = data[qid]['w'], data[qid]['c']
        assert len(ws) == reps, f'Missing reps for {qid}: got {len(ws)}, stderr={p.stderr[:300]}'
        res[qid] = {
            'wall_med_ms': statistics.median(ws),
            'cpu_med_ms': statistics.median(cs),
            'wall_reps_ms': ws,
            'cpu_reps_ms': cs,
        }
    return res

def run_prof_one(topo, db_path: str, arm_env: Dict[str, str], sql: str, out_json: str, threads: int = 64) -> Tuple[Dict[str, Any], float, float, str]:
    cmd = get_numactl_prefix(topo, '64c_1sock') + [PROF_BIN, '-readonly', '-csv', '-noheader', db_path]
    stdin_txt = f'SET threads = {threads};\n.timer on 6\n{sql}\n'
    env = os.environ.copy()
    env.update(arm_env)
    env['REV2_PROF_OUT'] = out_json
    p = subprocess.run(cmd, input=stdin_txt, env=env, capture_output=True, text=True)
    if p.returncode != 0:
        raise RuntimeError(f"run_prof_one failed rc={p.returncode}: stderr={p.stderr[:500]}")
    wall_ms, cpu_ms = 0.0, 0.0
    out_lines = []
    for ln in p.stdout.splitlines():
        m = TIMER_RE.search(ln)
        if m:
            wall_ms = float(m.group(1)) * 1000.0
            cpu_ms = (float(m.group(2)) + float(m.group(3))) * 1000.0
        else:
            out_lines.append(ln)
    prof = json.load(open(out_json)) if os.path.exists(out_json) else {}
    return prof, wall_ms, cpu_ms, '\n'.join(sorted(out_lines))

def paired_bootstrap_ci(num_vals: List[float], den_vals: List[float], seed: int = 2027) -> Dict[str, Any]:
    n = len(num_vals)
    ratios = [a / b if b > 0 else 1.0 for a, b in zip(num_vals, den_vals)]
    med = statistics.median(ratios)
    if n <= 5:
        # Exact enumeration for n=5 (5^5 = 3125)
        import itertools
        boots = sorted(statistics.median(comb) for comb in itertools.product(ratios, repeat=n))
    else:
        rng = random.Random(seed)
        boots = sorted(statistics.median([ratios[rng.randrange(n)] for _ in range(n)]) for _ in range(10000))
    lo = boots[int(0.025 * len(boots))]
    hi = boots[int(0.975 * len(boots))]
    # Two-sided sign/paired t-test on log ratios for Holm/BH adjustment
    logs = [math.log(max(r, 1e-9)) for r in ratios]
    mean_l = sum(logs) / n
    var_l = sum((x - mean_l) ** 2 for x in logs) / max(1, n - 1)
    se_l = math.sqrt(var_l / n) if var_l > 0 else 0.0
    t_stat = mean_l / se_l if se_l > 0 else (0.0 if abs(mean_l) < 1e-12 else math.copysign(1e6, mean_l))
    # Approximate two-sided p via Student-t using math.erf / incomplete beta (exact for df=n-1 via numerical integration)
    p_val = student_t_two_sided_p(abs(t_stat), n - 1)
    return {
        'n': n,
        'med_ratio': med,
        'ci95_lo': lo,
        'ci95_hi': hi,
        'num_med_ms': statistics.median(num_vals),
        'den_med_ms': statistics.median(den_vals),
        'p_raw': p_val,
        'ratios': ratios,
    }

def student_t_two_sided_p(t_abs: float, df: int) -> float:
    if t_abs == 0.0:
        return 1.0
    if t_abs > 1e4:
        return 1e-12
    # Numerical Simpson integration of Student-t PDF from 0 to t_abs
    c = math.gamma((df + 1) / 2.0) / (math.sqrt(df * math.pi) * math.gamma(df / 2.0))
    steps = 400
    h = t_abs / steps
    def f(x):
        return (1.0 + (x * x) / df) ** (-(df + 1) / 2.0)
    s = f(0.0) + f(t_abs) + 4.0 * sum(f((2 * i + 1) * h) for i in range(steps // 2)) + 2.0 * sum(f(2 * i * h) for i in range(1, steps // 2))
    cdf_half = c * s * h / 3.0
    return max(1e-12, min(1.0, 1.0 - 2.0 * cdf_half))

def bh_fdr(pvals: List[float]) -> List[float]:
    m = len(pvals)
    order = sorted(range(m), key=lambda i: pvals[i])
    adj = [1.0] * m
    prev = 1.0
    for rank_rev, idx in enumerate(reversed(order)):
        rank = m - rank_rev
        val = min(prev, pvals[idx] * m / rank)
        adj[idx] = val
        prev = val
    return adj

def main():
    t0 = time.time()
    topo = ca.discover_topology()
    suites = [
        ('JOB', IMDB_DB, load_job_queries()),
        ('ClickBench', CB_DB, load_cb_queries()),
        ('TPCH_SF30', TPCH_DB, load_tpch_queries()),
    ]
    print(f'Loaded suites: ' + ', '.join(f'{s}={len(qs)}' for s, _, qs in suites), flush=True)

    # === Phase 1: Full 178-Query PROF Census & Canonical Output Equivalence ===
    print('=== Phase 1: Full 178-Query PROF Census & Canonical Equivalence (4 arms) ===', flush=True)
    census: Dict[str, Dict[str, Any]] = {}
    equiv_failures = []
    # Note: ClickBench has tie-sensitive unordered LIMIT queries (CB_Q17,24,30,31,32,38,39,40,41) where row count & aggregate match; compare sorted output directly for all deterministic queries, and row-count for known non-deterministic tie-LIMIT CB queries.
    cb_tie_qids = {'CB_Q17', 'CB_Q24', 'CB_Q30', 'CB_Q31', 'CB_Q32', 'CB_Q38', 'CB_Q39', 'CB_Q40', 'CB_Q41'}
    for sname, db_path, queries in suites:
        census[sname] = {}
        for idx_q, (qid, sql) in enumerate(queries):
            census[sname][qid] = {}
            ref_out = None
            for arm_name, arm_env in PRIMARY_ARMS:
                pf = str(LOG_DIR / f'prof_{qid}_{arm_name}.json')
                prof, w_ms, c_ms, out_sorted = run_prof_one(topo, db_path, arm_env, sql, pf, threads=64)
                if arm_name == 'native':
                    ref_out = out_sorted
                else:
                    if qid in cb_tie_qids:
                        if len(out_sorted.splitlines()) != len(ref_out.splitlines()):
                            equiv_failures.append((qid, arm_name, 'rowcount_mismatch'))
                    elif out_sorted != ref_out:
                        equiv_failures.append((qid, arm_name, 'exact_mismatch'))
                census[sname][qid][arm_name] = {
                    'prof': prof,
                    'prof_wall_ms': w_ms,
                    'prof_cpu_ms': c_ms,
                }
            if (idx_q + 1) % 25 == 0 or (idx_q + 1) == len(queries):
                print(f'  Phase 1 [{sname}] {idx_q+1}/{len(queries)} done ({time.time()-t0:.1f}s)', flush=True)
    print(f'Phase 1 Equivalence Check: {len(equiv_failures)} failures: {equiv_failures[:5]}', flush=True)
    assert len(equiv_failures) == 0, f'Equivalence failures detected: {equiv_failures}'

    # Print Phase 1 diagnostic summary right away
    for sname, _, queries in suites:
        n_q = len(queries)
        n_strad = sum(1 for qid, _ in queries if census[sname][qid]['native']['prof'].get('segments_straddling_32', 0) > 0)
        n_elig_b = sum(1 for qid, _ in queries if census[sname][qid]['native']['prof'].get('segments_built_eligible', 0) > 0)
        tot_b_scan = sum(census[sname][qid]['native']['prof'].get('builds_from_scan', 0) for qid, _ in queries)
        tot_b_sel  = sum(census[sname][qid]['native']['prof'].get('builds_from_select', 0) for qid, _ in queries)
        tot_b_flt  = sum(census[sname][qid]['native']['prof'].get('builds_from_filter', 0) for qid, _ in queries)
        tot_w_mb   = sum(census[sname][qid]['native']['prof'].get('wasted_ensure_bytes', 0) for qid, _ in queries) / 1e6
        tot_ens_ms = sum(census[sname][qid]['native']['prof'].get('ns_ensure_total', 0) for qid, _ in queries) / 1e6
        tot_cpu_ms = sum(census[sname][qid]['native']['prof_cpu_ms'] for qid, _ in queries)
        print(f'  CENSUS [{sname}]: straddle={n_strad}/{n_q}, elig_built_q={n_elig_b}/{n_q}, build_sites(scan/sel/flt)={tot_b_scan}/{tot_b_sel}/{tot_b_flt}, wasted={tot_w_mb:.1f}MB, ens_ms/cpu_ms={tot_ens_ms:.1f}/{tot_cpu_ms:.1f} ({100*tot_ens_ms/max(1,tot_cpu_ms):.1f}%)', flush=True)

    # Save Phase 1 checkpoint immediately
    with open(REP_DIR / 'p0_2_census_checkpoint.json', 'w') as f:
        json.dump(census, f)

    # === Phase 2A: Full 178-Query Timed Counterfactual Sweep (N=5 randomized launch blocks, 64c_1sock) ===
    print('=== Phase 2A: Full 178-Query Timed Counterfactual (N=5 blocks, 4 arms, 64c_1sock) ===', flush=True)
    rng = random.Random(202702)
    N_FULL = 5
    full_raw: Dict[str, Dict[str, Dict[str, Dict[str, List[float]]]]] = {}
    for sname, db_path, queries in suites:
        full_raw[sname] = {arm: {qid: {'wall': [], 'cpu': []} for qid, _ in queries} for arm, _ in PRIMARY_ARMS}
        for blk in range(N_FULL):
            arm_order = list(PRIMARY_ARMS)
            rng.shuffle(arm_order)
            for arm_name, arm_env in arm_order:
                q_order = list(queries)
                rng.shuffle(q_order)
                res = run_timed_session(topo, '64c_1sock', 64, db_path, arm_env, q_order, warmups=1, reps=3)
                for qid, _ in queries:
                    full_raw[sname][arm_name][qid]['wall'].append(res[qid]['wall_med_ms'])
                    full_raw[sname][arm_name][qid]['cpu'].append(res[qid]['cpu_med_ms'])
            print(f'  Phase 2A [{sname}] block {blk+1}/{N_FULL} done ({time.time()-t0:.1f}s)', flush=True)

    # === Phase 2B: N=10 High-Power Deep Dive + Sensitivity Arms on Top Active Queries ===
    # Select top queries by native builds_from_select + builds_from_filter (or wasted_ensure_bytes) objectively from Phase 1!
    print('=== Phase 2B: N=10 Deep Dive (6 arms) on Top-20 High-Select/Filter-Build Queries ===', flush=True)
    scored_job = sorted(
        [(census['JOB'][qid]['native']['prof'].get('builds_from_select', 0) + census['JOB'][qid]['native']['prof'].get('builds_from_filter', 0),
          census['JOB'][qid]['native']['prof'].get('wasted_ensure_bytes', 0), qid, sql)
         for qid, sql in suites[0][2]],
        reverse=True
    )
    top_job = [(qid, sql) for _, _, qid, sql in scored_job[:15]]
    scored_cb = sorted(
        [(census['ClickBench'][qid]['native']['prof'].get('builds_from_select', 0) + census['ClickBench'][qid]['native']['prof'].get('builds_from_filter', 0),
          census['ClickBench'][qid]['native']['prof'].get('wasted_ensure_bytes', 0), qid, sql)
         for qid, sql in suites[1][2]],
        reverse=True
    )
    top_cb = [(qid, sql) for _, _, qid, sql in scored_cb[:5]]
    print('  Selected Top-15 JOB:', [q for q, _ in top_job], flush=True)
    print('  Selected Top-5 CB:', [q for q, _ in top_cb], flush=True)

    N_DEEP = 10
    deep_raw: Dict[str, Any] = {}
    for sname, db_path, qsubset in [('JOB_top15', IMDB_DB, top_job), ('CB_top5', CB_DB, top_cb)]:
        deep_raw[sname] = {arm: {qid: {'wall': [], 'cpu': []} for qid, _ in qsubset} for arm, _ in SENS_ARMS}
        for blk in range(N_DEEP):
            arm_order = list(SENS_ARMS)
            rng.shuffle(arm_order)
            for arm_name, arm_env in arm_order:
                q_order = list(qsubset)
                rng.shuffle(q_order)
                res = run_timed_session(topo, '64c_1sock', 64, db_path, arm_env, q_order, warmups=2, reps=5)
                for qid, _ in qsubset:
                    deep_raw[sname][arm_name][qid]['wall'].append(res[qid]['wall_med_ms'])
                    deep_raw[sname][arm_name][qid]['cpu'].append(res[qid]['cpu_med_ms'])
            print(f'  Phase 2B [{sname}] block {blk+1}/{N_DEEP} done ({time.time()-t0:.1f}s)', flush=True)

    # === Statistical Aggregation (Per-Query CIs + BH-FDR + Suite Distributions) ===
    full_summary: Dict[str, Any] = {}
    for sname, _, queries in suites:
        full_summary[sname] = {'per_arm': {}}
        for arm_name, _ in PRIMARY_ARMS:
            if arm_name == 'native':
                continue
            per_q = {}
            qids = [qid for qid, _ in queries]
            p_walls, p_cpus = [], []
            for qid in qids:
                rw = paired_bootstrap_ci(full_raw[sname][arm_name][qid]['wall'], full_raw[sname]['native'][qid]['wall'])
                rc = paired_bootstrap_ci(full_raw[sname][arm_name][qid]['cpu'],  full_raw[sname]['native'][qid]['cpu'])
                per_q[qid] = {'wall': rw, 'cpu': rc}
                p_walls.append(rw['p_raw'])
                p_cpus.append(rc['p_raw'])
            adj_w = bh_fdr(p_walls)
            adj_c = bh_fdr(p_cpus)
            for i, qid in enumerate(qids):
                per_q[qid]['wall']['q_bh'] = adj_w[i]
                per_q[qid]['cpu']['q_bh'] = adj_c[i]

            w_ratios = sorted(per_q[q]['wall']['med_ratio'] for q in qids)
            c_ratios = sorted(per_q[q]['cpu']['med_ratio'] for q in qids)
            # Total suite wall/cpu sum across all queries per block
            tot_w_arm = [sum(full_raw[sname][arm_name][q]['wall'][b] for q in qids) for b in range(N_FULL)]
            tot_w_nat = [sum(full_raw[sname]['native'][q]['wall'][b] for q in qids) for b in range(N_FULL)]
            tot_c_arm = [sum(full_raw[sname][arm_name][q]['cpu'][b] for q in qids) for b in range(N_FULL)]
            tot_c_nat = [sum(full_raw[sname]['native'][q]['cpu'][b] for q in qids) for b in range(N_FULL)]

            faster_w_ci = sum(1 for q in qids if per_q[q]['wall']['ci95_hi'] < 1.0)
            slower_w_ci = sum(1 for q in qids if per_q[q]['wall']['ci95_lo'] > 1.0)
            faster_w_bh = sum(1 for q in qids if per_q[q]['wall']['med_ratio'] < 1.0 and per_q[q]['wall']['q_bh'] < 0.05)
            slower_w_bh = sum(1 for q in qids if per_q[q]['wall']['med_ratio'] > 1.0 and per_q[q]['wall']['q_bh'] < 0.05)
            faster_c_ci = sum(1 for q in qids if per_q[q]['cpu']['ci95_hi'] < 1.0)
            slower_c_ci = sum(1 for q in qids if per_q[q]['cpu']['ci95_lo'] > 1.0)

            best_w_q = min(qids, key=lambda q: per_q[q]['wall']['med_ratio'])
            worst_w_q = max(qids, key=lambda q: per_q[q]['wall']['med_ratio'])
            best_c_q = min(qids, key=lambda q: per_q[q]['cpu']['med_ratio'])
            worst_c_q = max(qids, key=lambda q: per_q[q]['cpu']['med_ratio'])

            full_summary[sname]['per_arm'][arm_name] = {
                'n_queries': len(qids),
                'total_wall': paired_bootstrap_ci(tot_w_arm, tot_w_nat),
                'total_cpu': paired_bootstrap_ci(tot_c_arm, tot_c_nat),
                'wall_ratio_quantiles': {
                    'min': w_ratios[0], 'p10': w_ratios[int(0.1*len(w_ratios))],
                    'med': statistics.median(w_ratios), 'p90': w_ratios[int(0.9*len(w_ratios))], 'max': w_ratios[-1]
                },
                'cpu_ratio_quantiles': {
                    'min': c_ratios[0], 'p10': c_ratios[int(0.1*len(c_ratios))],
                    'med': statistics.median(c_ratios), 'p90': c_ratios[int(0.9*len(c_ratios))], 'max': c_ratios[-1]
                },
                'faster_w_ci': faster_w_ci, 'slower_w_ci': slower_w_ci,
                'faster_w_bh05': faster_w_bh, 'slower_w_bh05': slower_w_bh,
                'faster_c_ci': faster_c_ci, 'slower_c_ci': slower_c_ci,
                'best_wall_query': (best_w_q, per_q[best_w_q]['wall']['med_ratio']),
                'worst_wall_query': (worst_w_q, per_q[worst_w_q]['wall']['med_ratio']),
                'best_cpu_query': (best_c_q, per_q[best_c_q]['cpu']['med_ratio']),
                'worst_cpu_query': (worst_c_q, per_q[worst_c_q]['cpu']['med_ratio']),
                'per_query': per_q,
            }

    deep_summary: Dict[str, Any] = {}
    for sname, qsubset in [('JOB_top15', top_job), ('CB_top5', top_cb)]:
        deep_summary[sname] = {}
        qids = [q for q, _ in qsubset]
        for arm_name, _ in SENS_ARMS:
            if arm_name == 'native':
                continue
            per_q = {}
            for qid in qids:
                per_q[qid] = {
                    'wall': paired_bootstrap_ci(deep_raw[sname][arm_name][qid]['wall'], deep_raw[sname]['native'][qid]['wall']),
                    'cpu':  paired_bootstrap_ci(deep_raw[sname][arm_name][qid]['cpu'],  deep_raw[sname]['native'][qid]['cpu']),
                }
            tot_w_arm = [sum(deep_raw[sname][arm_name][q]['wall'][b] for q in qids) for b in range(N_DEEP)]
            tot_w_nat = [sum(deep_raw[sname]['native'][q]['wall'][b] for q in qids) for b in range(N_DEEP)]
            tot_c_arm = [sum(deep_raw[sname][arm_name][q]['cpu'][b] for q in qids) for b in range(N_DEEP)]
            tot_c_nat = [sum(deep_raw[sname]['native'][q]['cpu'][b] for q in qids) for b in range(N_DEEP)]
            deep_summary[sname][arm_name] = {
                'total_wall': paired_bootstrap_ci(tot_w_arm, tot_w_nat),
                'total_cpu': paired_bootstrap_ci(tot_c_arm, tot_c_nat),
                'per_query': per_q,
            }

    out = {
        'elapsed_s': time.time() - t0,
        'equiv_failures': equiv_failures,
        'census': census,
        'full_summary': full_summary,
        'full_raw': full_raw,
        'deep_summary': deep_summary,
        'deep_raw': deep_raw,
    }
    out_path = REP_DIR / 'p0_2_standard_counterfactual_summary.json'
    with open(out_path, 'w') as f:
        json.dump(out, f)

    print(f'=== P0-2 / P1-4 COMPLETE in {time.time()-t0:.1f}s -> {out_path} ===', flush=True)
    for sname in ['JOB', 'ClickBench', 'TPCH_SF30']:
        print(f'\n--- SUITE SUMMARY: {sname} (N=5, ratio = Arm / Native; <1.0 favors Arm) ---', flush=True)
        for arm_name in ['always_sparse', 'always_build', 'segment_aware_1']:
            s = full_summary[sname]['per_arm'][arm_name]
            tw, tc = s['total_wall'], s['total_cpu']
            wq, cq = s['wall_ratio_quantiles'], s['cpu_ratio_quantiles']
            print(f"  {arm_name:16s}: TotW={tw['med_ratio']:.4f}x [{tw['ci95_lo']:.4f},{tw['ci95_hi']:.4f}] | TotC={tc['med_ratio']:.4f}x [{tc['ci95_lo']:.4f},{tc['ci95_hi']:.4f}] | W(med={wq['med']:.3f}, best={s['best_wall_query'][0]}:{s['best_wall_query'][1]:.3f}x, worst={s['worst_wall_query'][0]}:{s['worst_wall_query'][1]:.3f}x) | CI(faster/slower) W={s['faster_w_ci']}/{s['slower_w_ci']} C={s['faster_c_ci']}/{s['slower_c_ci']} BH05_W={s['faster_w_bh05']}/{s['slower_w_bh05']}", flush=True)

if __name__ == '__main__':
    main()
