#!/usr/bin/env python3
"""Rev4 ClickHouse Closure Suite addressing:
- W1: Unified N=5 fresh-launch HTTP campaign for Bare_Count, Bare_Len, Bare_Sub1 (= StrOut),
      NumOut (at both 250K and 500K NDV), and Op1_Expr (default bs=65409 vs 65536),
      eliminating any cross-campaign discrepancy between Bare_Sub1 and StrOut.
- W5: Same-kernel output-cardinality control on a 45M-row, 250K-input-NDV, 48-byte table
      (w5_outcard_str / w5_outcard_lc) holding table, input NDV, kernel (FunctionSubstring),
      output width (8 B), and output type (LC(String)) 100% constant while sweeping ONLY
      output dictionary cardinality out_ndv in {1, 16, 256, 4096, 32768, 250000}
      (N=5 timed + 24-frame caller-disambiguated trace_log).
"""
import json, os, random, statistics, sys, time
from pathlib import Path
from typing import Any, Dict, List

sys.path.insert(0, '/root/phase0_memsnap/vldb_paper/rev2_vldb/scripts')
import run_p0_3_clickhouse_controlled as p03
import run_rev3_ch_w1_w4_w6 as r3
sys.path.insert(0, '/root/phase0_memsnap/vldb_paper/full_v1/scripts')
import common_affinity as ca

REV2 = Path('/root/phase0_memsnap/vldb_paper/rev2_vldb')
CH_ROOT = p03.CH_ROOT
PART_DIR = REV2 / 'reports/rev4_ch_parts'
PART_DIR.mkdir(parents=True, exist_ok=True)
OUT_PATH = REV2 / 'reports/rev4_ch_w1_w5_summary.json'

W5_OFFSETS = [
    (1,      1),
    (16,     9),
    (256,    17),
    (4096,   25),
    (32768,  33),
    (250000, 41),
]

def ensure_w5_tables(srv: r3.CHServerHTTP) -> Dict[str, Any]:
    existing = set(ln.strip() for ln in srv.query('SHOW TABLES').splitlines() if ln.strip())
    need_build = not ('w5_outcard_str' in existing and 'w5_outcard_lc' in existing)
    if not need_build:
        chk = json.loads(srv.query('SELECT count() AS c, min(length(s)) AS mn, max(length(s)) AS mx, uniqExact(substring(s, 17, 8)) AS u256 FROM w5_outcard_lc FORMAT JSONEachRow').strip())
        if int(chk['c']) != 45_000_000 or int(chk['mn']) != 48 or int(chk['mx']) != 48 or int(chk['u256']) != 256:
            need_build = True
    if need_build:
        print('  Building 45M-row 48B w5_outcard_str & w5_outcard_lc (exact bijective 8B slices)...', flush=True)
        for t in ['w5_outcard_str', 'w5_outcard_lc']:
            srv.query(f'DROP TABLE IF EXISTS {t} SYNC')
        srv.query('''
            CREATE TABLE w5_outcard_str (id UInt64, s String CODEC(LZ4))
            ENGINE = MergeTree ORDER BY id
        ''')
        srv.query('''
            CREATE TABLE w5_outcard_lc (id UInt64, s LowCardinality(String) CODEC(LZ4))
            ENGINE = MergeTree ORDER BY id
        ''')
        # Bijective 32-bit odd-multiplier mixer + leftPad(..., 8, '0') ensures exact 8 uppercase hex chars & ZERO collisions
        gen_expr = '''
            concat(
                leftPad(hex(toUInt32(1013904223)), 8, '0'),
                leftPad(hex(toUInt32(toUInt64(did % 16) * 2654435761 + 16 * 1013904223)), 8, '0'),
                leftPad(hex(toUInt32(toUInt64(did % 256) * 2654435761 + 256 * 1013904223)), 8, '0'),
                leftPad(hex(toUInt32(toUInt64(did % 4096) * 2654435761 + 4096 * 1013904223)), 8, '0'),
                leftPad(hex(toUInt32(toUInt64(did % 32768) * 2654435761 + 32768 * 1013904223)), 8, '0'),
                leftPad(hex(toUInt32(toUInt64(did) * 2654435761 + 250000 * 1013904223)), 8, '0')
            )
        '''
        insert_sql_str = f'''
            INSERT INTO w5_outcard_str
            SELECT
                number AS id,
                {gen_expr} AS s
            FROM (
                SELECT number, intHash64(number) % 250000 AS did
                FROM numbers_mt(45000000)
            )
        '''
        srv.query(insert_sql_str, {'max_insert_threads': 64, 'max_threads': 64})
        srv.query('OPTIMIZE TABLE w5_outcard_str FINAL', {'max_threads': 64})
        srv.query('INSERT INTO w5_outcard_lc SELECT id, s FROM w5_outcard_str', {'max_insert_threads': 64, 'max_threads': 64})
        srv.query('OPTIMIZE TABLE w5_outcard_lc FINAL', {'max_threads': 64})

    # Verify exact row count, byte width, input NDV, and every single slice's exact output NDV!
    audit = {}
    for t in ['w5_outcard_str', 'w5_outcard_lc']:
        meta = json.loads(srv.query(f'''
            SELECT
                count() AS rows,
                min(length(s)) AS min_len,
                max(length(s)) AS max_len,
                uniqExact(s) AS input_ndv,
                uniqExact(substring(s, 1, 8))  AS out_ndv_1,
                uniqExact(substring(s, 9, 8))  AS out_ndv_16,
                uniqExact(substring(s, 17, 8)) AS out_ndv_256,
                uniqExact(substring(s, 25, 8)) AS out_ndv_4096,
                uniqExact(substring(s, 33, 8)) AS out_ndv_32768,
                uniqExact(substring(s, 41, 8)) AS out_ndv_250000,
                any(s) AS sample
            FROM {t} FORMAT JSONEachRow
        ''').strip())
        assert int(meta['rows']) == 45_000_000, f'Bad rows: {meta}'
        assert int(meta['min_len']) == 48 and int(meta['max_len']) == 48, f'Bad len: {meta}'
        assert int(meta['input_ndv']) == 250_000, f'Bad input_ndv: {meta}'
        for exp_k, _ in W5_OFFSETS:
            got = int(meta[f'out_ndv_{exp_k}'])
            assert got == exp_k, f'Bad out_ndv_{exp_k}: got {got}'
        parts = [ln.strip() for ln in srv.query(f"SELECT name FROM system.parts WHERE active AND table='{t}'").splitlines() if ln.strip()]
        tdir = CH_ROOT / 'data/data/default' / t
        sb = {}
        for pn in parts:
            for f in (tdir / pn).iterdir():
                if f.is_file() and f.name.endswith('.bin'):
                    sb[f.name] = sb.get(f.name, 0) + f.stat().st_size
        meta['active_parts'] = len(parts)
        meta['active_bin_mib'] = round(sum(sb.values()) / (1024.0 * 1024.0), 3)
        meta['stream_bytes'] = sb
        audit[t] = meta
    print(f'  W5 verified: str={audit["w5_outcard_str"]["active_bin_mib"]} MiB, lc={audit["w5_outcard_lc"]["active_bin_mib"]} MiB, all 6 out_ndv exact!', flush=True)
    return audit

def main():
    t0 = time.time()
    topo = ca.discover_topology()
    res: Dict[str, Any] = {'timestamp': time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime())}

    # =========================================================================
    # PART 1: Build/Verify W5 Table + 24-Frame Caller-Disambiguated Traces
    # =========================================================================
    p1_file = PART_DIR / 'part1_w5_setup_traces.json'
    if p1_file.exists():
        print('=== PART 1: RESUMING from part1_w5_setup_traces.json ===', flush=True)
        p1 = json.loads(p1_file.read_text())
    else:
        print('=== PART 1: W5 Table Verification + 24-Frame Traces ===', flush=True)
        srv = r3.CHServerHTTP(topo, CH_ROOT, aff_mode='64c_1sock', max_dict_size=1048576, single_dict=0, max_threads=64)
        srv.start()
        try:
            w5_audit = ensure_w5_tables(srv)
            ptasks = []
            for k, off in W5_OFFSETS:
                ptasks.append((f'w5_out{k}_lc_bare', f'SELECT count(), sum(length(substring(s, {off}, 8))) FROM w5_outcard_lc', None, 3))
            for k, off in [(1, 1), (4096, 25), (250000, 41)]:
                ptasks.append((f'w5_out{k}_lc_cast', f'SELECT count(), sum(length(substring(CAST(s AS String), {off}, 8))) FROM w5_outcard_lc', None, 3))
                ptasks.append((f'w5_out{k}_str', f'SELECT count(), sum(length(substring(s, {off}, 8))) FROM w5_outcard_str', None, 3))
            traces = r3.profile_v3_batch(srv, ptasks)
            for k, _ in W5_OFFSETS:
                t = traces[f'w5_out{k}_lc_bare']
                p = t['pct']
                ov = t['audit_overlap']
                print(f'  W5 TRACE out_ndv={k:6d} n={t["total_samples"]:5d} | reb={p["output_dict_rebuild"]:5.1f}% (revIdx={ov["output_dict_rebuild_with_ReverseIndex_or_uniqueInsertRange"]}) min={p["input_minimal_extract"]:4.1f}% cmp={p["dict_compaction"]:4.1f}% kern={p["string_expr_kernel"]:5.1f}% scan={p["storage_scan_decode"]:5.1f}%', flush=True)
            p1 = {'w5_table_audit': w5_audit, 'w5_traces_v3': traces}
            p1_file.write_text(json.dumps(p1, indent=2))
            print(f'=== PART 1 SAVED ({time.time()-t0:.1f}s) ===', flush=True)
        finally:
            srv.stop()

    # =========================================================================
    # PART 2: Unified N=5 Timed Suite (W1 Unified Bare/StrOut/NumOut + W5 Same-Kernel Sweep)
    # =========================================================================
    p2_file = PART_DIR / 'part2_w1_w5_timed.json'
    if p2_file.exists():
        print('=== PART 2: RESUMING from part2_w1_w5_timed.json ===', flush=True)
        p2 = json.loads(p2_file.read_text())
    else:
        print(f'=== PART 2: Unified N=5 Timed Campaign (W1 + W5, warmups=2, reps=5) ({time.time()-t0:.1f}s) ===', flush=True)
        rng = random.Random(2027061)
        tasks_base: List[tuple] = []

        # --- W1 Unified Bare Decomposition & Causal Output-Type on ndv_250000_L24 & ndv_500000_L24 ---
        tasks_base.append(('w1_250k_Bare_Count_str', 'SELECT count() FROM ndv_250000_L24_str', None))
        tasks_base.append(('w1_250k_Bare_Count_lc_bare', 'SELECT count() FROM ndv_250000_L24_lc', None))
        for arm, tbl, expr in [
            ('str', 'ndv_250000_L24_str', 's'),
            ('lc_bare', 'ndv_250000_L24_lc', 's'),
            ('lc_tostr', 'ndv_250000_L24_lc', 'toString(s)'),
            ('lc_cast', 'ndv_250000_L24_lc', 'CAST(s AS String)'),
        ]:
            tasks_base.append((f'w1_250k_Bare_Len_{arm}', f'SELECT count(), sum(length({expr})) FROM {tbl}', None))
            tasks_base.append((f'w1_250k_Bare_Sub1_StrOut_{arm}', f'SELECT count(), sum(length(substring({expr}, 3, 8))) FROM {tbl}', None))
            tasks_base.append((f'w1_250k_NumOut_{arm}', f"SELECT count(), sum(position({expr}, 'A7')) FROM {tbl}", None))
            # Unified Op1_Expr check at default max_block_size (65409) vs explicit 65536
            if arm in ('str', 'lc_bare', 'lc_cast'):
                op1_sql = f'SELECT count(), sum(length({expr})), sum(length(substring({expr}, 2, 4))), sum(length(substring({expr}, 4, 4))) FROM {tbl}'
                tasks_base.append((f'w1_250k_Op1_defbs_{arm}', op1_sql, None))
                tasks_base.append((f'w1_250k_Op1_bs65536_{arm}', op1_sql, {'max_block_size': 65536}))

        for arm, tbl, expr in [
            ('str', 'ndv_500000_L24_str', 's'),
            ('lc_bare', 'ndv_500000_L24_lc', 's'),
            ('lc_tostr', 'ndv_500000_L24_lc', 'toString(s)'),
            ('lc_cast', 'ndv_500000_L24_lc', 'CAST(s AS String)'),
        ]:
            tasks_base.append((f'w1_500k_Bare_Sub1_StrOut_{arm}', f'SELECT count(), sum(length(substring({expr}, 3, 8))) FROM {tbl}', None))
            tasks_base.append((f'w1_500k_NumOut_{arm}', f"SELECT count(), sum(position({expr}, 'A7')) FROM {tbl}", None))

        # --- W5 Same-Kernel Output-Cardinality Sweep (all 6 offsets x 3 arms) ---
        for k, off in W5_OFFSETS:
            for arm, tbl, expr in [
                ('str', 'w5_outcard_str', 's'),
                ('lc_bare', 'w5_outcard_lc', 's'),
                ('lc_cast', 'w5_outcard_lc', 'CAST(s AS String)'),
            ]:
                tasks_base.append((f'w5_out{k}_{arm}', f'SELECT count(), sum(length(substring({expr}, {off}, 8))) FROM {tbl}', None))

        raw: Dict[str, List[Dict[str, Any]]] = {k: [] for k, _, _ in tasks_base}
        for blk in range(5):
            srv = r3.CHServerHTTP(topo, CH_ROOT, aff_mode='64c_1sock', max_dict_size=1048576, single_dict=0, max_threads=64)
            srv.start()
            try:
                t_ord = list(tasks_base)
                rng.shuffle(t_ord)
                out = r3.run_block_queries(srv, t_ord, f'rev4_b{blk}', default_threads=64, warmups=2, reps=5)
                for k, v in out.items():
                    raw[k].append(v)
            finally:
                srv.stop()
            print(f'  Rev4 CH block {blk+1}/5 done ({time.time()-t0:.1f}s)', flush=True)

        # Summarize W1
        w1_sum = {
            'ndv250k_Bare_Count': {
                'lc_bare_vs_str': r3.pack_ci(raw, 'w1_250k_Bare_Count_lc_bare', 'w1_250k_Bare_Count_str'),
            },
        }
        for prefix in ['w1_250k_Bare_Len', 'w1_250k_Bare_Sub1_StrOut', 'w1_250k_NumOut',
                       'w1_500k_Bare_Sub1_StrOut', 'w1_500k_NumOut']:
            w1_sum[prefix] = {
                'lc_bare_vs_str': r3.pack_ci(raw, f'{prefix}_lc_bare', f'{prefix}_str'),
                'lc_tostr_vs_str': r3.pack_ci(raw, f'{prefix}_lc_tostr', f'{prefix}_str'),
                'lc_cast_vs_str': r3.pack_ci(raw, f'{prefix}_lc_cast', f'{prefix}_str'),
                'lc_cast_vs_lc_bare': r3.pack_ci(raw, f'{prefix}_lc_cast', f'{prefix}_lc_bare'),
            }
            d = w1_sum[prefix]
            print(f'  W1 {prefix:26s}: bare/str={d["lc_bare_vs_str"]["wall"]["med_ratio"]:.3f}W/{d["lc_bare_vs_str"]["cpu"]["med_ratio"]:.3f}C | cast/str={d["lc_cast_vs_str"]["wall"]["med_ratio"]:.3f}W/{d["lc_cast_vs_str"]["cpu"]["med_ratio"]:.3f}C | cast/bare={d["lc_cast_vs_lc_bare"]["cpu"]["med_ratio"]:.3f}C', flush=True)

        for tag in ['w1_250k_Op1_defbs', 'w1_250k_Op1_bs65536']:
            w1_sum[tag] = {
                'lc_bare_vs_str': r3.pack_ci(raw, f'{tag}_lc_bare', f'{tag}_str'),
                'lc_cast_vs_str': r3.pack_ci(raw, f'{tag}_lc_cast', f'{tag}_str'),
                'lc_cast_vs_lc_bare': r3.pack_ci(raw, f'{tag}_lc_cast', f'{tag}_lc_bare'),
            }
            d = w1_sum[tag]
            print(f'  W1 {tag:26s}: bare/str={d["lc_bare_vs_str"]["wall"]["med_ratio"]:.3f}W/{d["lc_bare_vs_str"]["cpu"]["med_ratio"]:.3f}C | cast/bare={d["lc_cast_vs_lc_bare"]["cpu"]["med_ratio"]:.3f}C', flush=True)

        # Summarize W5
        w5_sum = {}
        for k, off in W5_OFFSETS:
            w5_sum[str(k)] = {
                'offset': off,
                'lc_bare_vs_str': r3.pack_ci(raw, f'w5_out{k}_lc_bare', f'w5_out{k}_str'),
                'lc_cast_vs_str': r3.pack_ci(raw, f'w5_out{k}_lc_cast', f'w5_out{k}_str'),
                'lc_cast_vs_lc_bare': r3.pack_ci(raw, f'w5_out{k}_lc_cast', f'w5_out{k}_lc_bare'),
                'lc_bare_vs_out1': r3.pack_ci(raw, f'w5_out{k}_lc_bare', 'w5_out1_lc_bare'),
                'str_vs_out1': r3.pack_ci(raw, f'w5_out{k}_str', 'w5_out1_str'),
            }
            d = w5_sum[str(k)]
            b = d['lc_bare_vs_str']
            c = d['lc_cast_vs_str']
            cb = d['lc_cast_vs_lc_bare']
            print(f'  W5 out_ndv={k:6d} (off={off:2d}): bare/str={b["wall"]["med_ratio"]:6.3f}W/{b["cpu"]["med_ratio"]:6.3f}C (absW={b["abs_num"]["wall_med_ms"]:5.1f} vs {b["abs_den"]["wall_med_ms"]:4.1f}ms) | cast/str={c["wall"]["med_ratio"]:.3f}W/{c["cpu"]["med_ratio"]:.3f}C | cast/bare={cb["cpu"]["med_ratio"]:.3f}C', flush=True)

        p2 = {'w1_unified': w1_sum, 'w5_same_kernel': w5_sum, 'raw': raw}
        p2_file.write_text(json.dumps(p2, indent=2))
        print(f'=== PART 2 SAVED ({time.time()-t0:.1f}s) ===', flush=True)

    res.update({
        'w5_table_audit': p1['w5_table_audit'],
        'w5_traces_v3': p1['w5_traces_v3'],
        'w1_unified_n5': p2['w1_unified'],
        'w5_same_kernel_n5': p2['w5_same_kernel'],
        'raw_n5': p2['raw'],
        'elapsed_s': round(time.time() - t0, 1),
    })
    OUT_PATH.write_text(json.dumps(res, indent=2))
    print(f'=== REV4_CH_W1_W5_DONE in {res["elapsed_s"]}s -> {OUT_PATH} ===', flush=True)

if __name__ == '__main__':
    main()
