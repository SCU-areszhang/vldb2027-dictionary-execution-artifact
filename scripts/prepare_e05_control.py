#!/usr/bin/env python3
"""Generate the fixed-layout DICT_FSST control used by E1 and Figure 2.

The sparse table builder and boundary-aware selectors are from the original
full_v1/scripts/gen_b1_data.py. This entry point prepares only the sparse table.
"""
import argparse
import json
import os
import subprocess
import tempfile
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple


def log(message: str) -> None:
    print(message, flush=True)


E05_ROW_GROUPS = 684


E05_RG_ROWS = 122_880


E05_VEC_ROWS = 2_048


E05_TOTAL_ROWS = E05_ROW_GROUPS * E05_RG_ROWS  # 84,049,920


E05_EPOCH_ROWS = 16_384


E05_EPOCHS_PER_SUPERWIN = 90


E05_SUPERWIN_ROWS = E05_EPOCH_ROWS * E05_EPOCHS_PER_SUPERWIN  # 1,474,560


THR_SPECS = [
    ("sel_thr_31", 31, 33_792),
    ("sel_thr_32", 32, 32_736),
    ("sel_thr_33", 33, 31_744),
    ("sel_thr_128", 128, 8_184),
    ("sel_thr_512", 512, 2_046),
    ("sel_thr_1024", 1024, 1_023),
    ("sel_thr_1", 1, 32_768),
    ("sel_thr_1_dense", 1024, 32),
    ("sel_thr_8", 8, 32_768),
    ("sel_thr_8_dense", 1024, 256),
    ("sel_thr_32_m262k", 32, 8_192),
]


def run_duckdb_sql(
    binary: str,
    db_path: str,
    sql: str,
    readonly: bool = False,
    json_output: bool = False,
    timeout: int = 7200,
    extra_env: Optional[Dict[str, str]] = None,
    include_stderr: bool = False,
) -> str:
    cmd = [binary, "-batch", "-bail"]
    if readonly:
        cmd.append("-readonly")
    if json_output:
        cmd.append("-json")
    cmd.append(db_path)

    env = os.environ.copy()
    if extra_env:
        env.update(extra_env)
    proc = subprocess.run(cmd, input=sql, text=True, capture_output=True, timeout=timeout, env=env)
    if proc.returncode != 0:
        raise RuntimeError(
            "DuckDB failed (rc=%d, bin=%s, db=%s):\nSTDERR:\n%s\nSTDOUT:\n%s"
            % (proc.returncode, binary, db_path, proc.stderr, proc.stdout)
        )
    return (proc.stdout + "\n" + proc.stderr) if include_stderr else proc.stdout


def parse_duckdb_json(raw: str) -> List[Dict[str, Any]]:
    raw_s = raw.strip()
    if not raw_s:
        return []
    return json.loads(raw_s)


def thr_row_cond_sql(rvec_expr: str, k: int) -> str:
    return "(%s = 0 OR (((%s) * %d) // %d) != ((((%s) - 1) * %d) // %d))" % (
        rvec_expr, rvec_expr, k, E05_VEC_ROWS, rvec_expr, k, E05_VEC_ROWS
    )


def thr_select_sql(vec_expr: str, rvec_expr: str, k: int, active_vecs: int, total_vecs: int) -> str:
    vec_cond = "(%s >= 0 AND %s < %d AND (%s = 0 OR (((%s) * %d) // %d) != ((((%s) - 1) * %d) // %d)))" % (
        vec_expr, vec_expr, total_vecs, vec_expr, vec_expr, active_vecs, total_vecs, vec_expr, active_vecs, total_vecs
    )
    row_cond = thr_row_cond_sql(rvec_expr, k)
    return "CASE WHEN (%s) AND (%s) THEN 1::UINTEGER ELSE 1000::UINTEGER END" % (vec_cond, row_cond)


def build_e05_sparse_base_sql(table_name: str, num_rows: int = E05_TOTAL_ROWS, hex_blocks: int = 6) -> str:
    """
    Phase 1 for e05_sparse_eligible:
    Generates deterministic 125B strings (rho_seg <= 8.0, 100% DICT_FSST) + H1 selectors.
    All vector-level selectors (H3, 31/32/33 thresholds, prior-built, (32,32) vs (31,33))
    are constructed in Phase 2 directly on actual physical segment boundaries [seg_start, seg_end).
    """
    hex_fmt = "%016x" * hex_blocks
    hash_args = ",\n        ".join(
        "CAST(hash((CASE WHEN r_mod32 IN (0, 1) THEN super_win WHEN (r_vec %% 128) = 2 OR (r_vec %% 8) = 3 THEN 0 ELSE (super_win * 90 + sub_e + 1) END) + %d, local_id * %d + %d) AS UBIGINT)"
        % (b * 1000003, b * 31 + 1, b * 999983)
        for b in range(hex_blocks)
    )
    return """
SET threads = 1;
SET memory_limit = '64GB';
DROP TABLE IF EXISTS %s;
CREATE TABLE %s AS
WITH coords AS (
    SELECT
        CAST(i AS UINTEGER) AS id,
        CAST(i // %d AS BIGINT) AS super_win,
        CAST((i // %d) %% %d AS BIGINT) AS sub_e,
        CAST(i %% %d AS BIGINT) AS r_epoch,
        CAST(i %% %d AS BIGINT) AS r_vec,
        CAST((i %% %d) %% 32 AS BIGINT) AS r_mod32,
        CAST((i %% %d) // 32 AS BIGINT) AS slot_64
    FROM range(0, %d) tbl(i)
),
assigned AS (
    SELECT
        *,
        CASE
            WHEN r_mod32 = 0 THEN
                CAST(sub_e * 16 + ((r_epoch // 256) %% 16) AS UINTEGER)
            WHEN r_mod32 = 1 AND (slot_64 %% 8) = 0 THEN
                CAST((sub_e * 16 + (r_epoch // 256)) %% 1440 AS UINTEGER)
            WHEN r_mod32 = 1 THEN
                CAST((sub_e * 16 + ((r_epoch // 2048) * 56 + ((slot_64 // 8) * 7 + (slot_64 %% 8) - 1))) %% 1440 AS UINTEGER)
            WHEN (r_vec %% 128) = 2 THEN
                CAST(1800 + ((id // 128) %% 64) AS UINTEGER)
            WHEN (r_vec %% 8) = 3 THEN
                CAST(1800 + ((id // 8) %% 64) AS UINTEGER)
            ELSE
                CAST(1864 + (hash(id) %% 2700) AS UINTEGER)
        END AS local_id
    FROM coords
)
SELECT
    id,
    printf(
        'vldb27_eab_f1_sp_w%%04x_k%%04x_%s',
        CAST(CASE WHEN r_mod32 IN (0, 1) THEN super_win WHEN (r_vec %% 128) = 2 OR (r_vec %% 8) = 3 THEN 0 ELSE (super_win * 90 + sub_e + 1) END AS UINTEGER),
        local_id,
        %s
    ) AS s,
    local_id,
    CASE WHEN r_mod32 = 0 THEN CAST((slot_64 %% 8) + 1 AS UINTEGER) ELSE 1000::UINTEGER END AS sel_h1_conc,
    CASE WHEN r_mod32 = 1 THEN CAST((slot_64 %% 8) + 1 AS UINTEGER) ELSE 1000::UINTEGER END AS sel_h1_spread
FROM assigned;
CHECKPOINT;
""" % (
        table_name,
        table_name,
        E05_SUPERWIN_ROWS,
        E05_EPOCH_ROWS, E05_EPOCHS_PER_SUPERWIN,
        E05_EPOCH_ROWS,
        E05_VEC_ROWS,
        E05_VEC_ROWS,
        E05_VEC_ROWS,
        num_rows,
        hex_fmt,
        hash_args,
    )


def inspect_table_storage(
    binary: str,
    db_path: str,
    table_name: str,
    column_name: str,
    use_segment_info: bool = True,
) -> List[Dict[str, Any]]:
    if use_segment_info:
        sql = """
SELECT
    row_group_id,
    column_name,
    segment_id,
    segment_type,
    start,
    count,
    compression,
    stats,
    segment_info
FROM pragma_storage_info('%s', include_segment_info=true)
WHERE column_name = '%s' AND segment_type = 'VARCHAR'
ORDER BY row_group_id, segment_id;
""" % (table_name, column_name)
    else:
        sql = """
SELECT
    row_group_id,
    column_name,
    segment_id,
    segment_type,
    start,
    count,
    compression,
    stats
FROM pragma_storage_info('%s')
WHERE column_name = '%s' AND segment_type = 'VARCHAR'
ORDER BY row_group_id, segment_id;
""" % (table_name, column_name)
    return parse_duckdb_json(run_duckdb_sql(binary, db_path, sql, readonly=True, json_output=True))


def get_cumulative_segment_ranges(rows: List[Dict[str, Any]]) -> List[Tuple[int, int]]:
    ranges: List[Tuple[int, int]] = []
    cum_start = 0
    for r in rows:
        cnt = int(r["count"])
        ranges.append((cum_start, cum_start + cnt))
        cum_start += cnt
    return ranges


def compute_pure_rg_vector_meta(
    seg_ranges: List[Tuple[int, int]],
    thr_specs: List[Tuple[str, int, int]],
) -> Tuple[List[Tuple[int, int, int, int, int, int, int, int]], int, int]:
    """
    Compute pure single-segment full RowGroup 2048-row vector metadata:
    A RowGroup vector `vec_rg = rowid // 2048` is pure iff
    `seg_start <= vec_rg * 2048` AND `(vec_rg + 1) * 2048 <= seg_end`.
    """
    seg_meta_rows: List[Tuple[int, int, int, int, int, int, int, int]] = []
    cum_pure = 0
    max_pure = 0
    for idx, (st, en) in enumerate(seg_ranges):
        first_pure_vec = (st + E05_VEC_ROWS - 1) // E05_VEC_ROWS
        last_pure_vec_excl = en // E05_VEC_ROWS
        pure_vecs = last_pure_vec_excl - first_pure_vec
        if pure_vecs < 2:
            raise AssertionError(
                "Segment %d [%d, %d) has < 2 pure RG 2048-row vectors (%d)" % (idx, st, en, pure_vecs)
            )
        pairs_in_seg = pure_vecs // 2
        seg_meta_rows.append((idx, st, en, first_pure_vec, last_pure_vec_excl, pure_vecs, pairs_in_seg, cum_pure))
        cum_pure += pure_vecs
        if pure_vecs > max_pure:
            max_pure = pure_vecs

    total_pure_vecs = cum_pure
    max_act = max(act for _, _, act in thr_specs)
    if total_pure_vecs < max_act:
        raise AssertionError(
            "Insufficient pure RG vectors: %d < required max_act=%d" % (total_pure_vecs, max_act)
        )
    return seg_meta_rows, total_pure_vecs, max_pure


def build_pure_rg_blockd_sql(
    src_table: str,
    out_table: str,
    seg_meta_rows: List[Tuple[int, int, int, int, int, int, int, int]],
    total_pure_vecs: int,
    max_pure: int,
    specs: List[Tuple[str, int, int]],
) -> str:
    """
    Build `out_table` from `src_table` preserving (id, s, comp_id, sel_h1_*, sel_h3_*)
    verbatim while setting all Block D columns strictly inside pure single-segment
    RowGroup 2048-row vectors (`vec_rg = id // 2048`).
    """
    seg_values = ", ".join(
        "(%d::INTEGER, %d::BIGINT, %d::BIGINT, %d::BIGINT, %d::BIGINT, %d::BIGINT, %d::BIGINT, %d::BIGINT)" % row
        for row in seg_meta_rows
    )
    thr_col_sql = ",\n    ".join(
        "%s AS %s" % (
            thr_select_sql(
                "COALESCE(pm.pure_vec_idx, -1)",
                "(t.id % 2048)",
                k,
                act,
                total_pure_vecs,
            ),
            col,
        )
        for col, k, act in specs
    )
    cond_31 = thr_row_cond_sql("(t.id % 2048)", 31)
    cond_64 = thr_row_cond_sql("(t.id % 2048)", 64)

    return """
SET threads = 1;
SET memory_limit = '64GB';
CREATE TEMP TABLE _sp_segs_d(
    seg_idx INTEGER,
    seg_start BIGINT,
    seg_end BIGINT,
    first_pure_vec BIGINT,
    last_pure_vec_excl BIGINT,
    pure_vecs BIGINT,
    pairs_in_seg BIGINT,
    cum_pure BIGINT
);
INSERT INTO _sp_segs_d VALUES %s;

CREATE TEMP TABLE _pure_vec_map AS
SELECT
    (sg.first_pure_vec + g.k)::BIGINT AS vec_rg,
    sg.seg_idx,
    g.k::BIGINT AS pure_in_seg,
    (sg.cum_pure + g.k)::BIGINT AS pure_vec_idx,
    sg.pure_vecs,
    sg.pairs_in_seg
FROM _sp_segs_d sg, generate_series(0, %d) g(k)
WHERE g.k < sg.pure_vecs;

-- Causal (32, 32) vs (31, 33) matched-total-survivor pair across consecutive pure RG vectors
-- (2*p, 2*p+1) strictly inside the same physical segment, matching exact (comp_id, s) on swap row.
CREATE TEMP TABLE _pair_cands AS
SELECT
    pm.seg_idx,
    pm.pure_in_seg // 2 AS pair_in_seg,
    pm.pure_in_seg %% 2 AS side,
    t.id,
    t.comp_id,
    t.s
FROM %s t
JOIN _pure_vec_map pm
  ON (t.id // 2048) = pm.vec_rg
WHERE pm.pure_in_seg < pm.pairs_in_seg * 2
  AND (t.id %% 8) = 3;

CREATE TEMP TABLE _pair_evens AS
SELECT seg_idx, pair_in_seg, comp_id, s, MIN(id) AS a_id
FROM _pair_cands
WHERE side = 0
GROUP BY seg_idx, pair_in_seg, comp_id, s;

CREATE TEMP TABLE _pair_odds AS
SELECT seg_idx, pair_in_seg, comp_id, s, MIN(id) AS b_id
FROM _pair_cands
WHERE side = 1
GROUP BY seg_idx, pair_in_seg, comp_id, s;

CREATE TEMP TABLE _pair_matched AS
SELECT seg_idx, pair_in_seg, a_id, b_id
FROM (
    SELECT
        e.seg_idx,
        e.pair_in_seg,
        e.a_id,
        o.b_id,
        ROW_NUMBER() OVER (PARTITION BY e.seg_idx, e.pair_in_seg ORDER BY e.a_id, o.b_id) AS rn
    FROM _pair_evens e
    JOIN _pair_odds o
      ON e.seg_idx = o.seg_idx
     AND e.pair_in_seg = o.pair_in_seg
     AND e.comp_id = o.comp_id
     AND e.s = o.s
)
WHERE rn = 1;

CREATE TEMP TABLE _pair_shared AS
SELECT id
FROM (
    SELECT
        t.id,
        pm.pure_in_seg %% 2 AS side,
        ROW_NUMBER() OVER (PARTITION BY pm.seg_idx, pm.pure_in_seg ORDER BY t.id) AS rn_sh
    FROM %s t
    JOIN _pure_vec_map pm
      ON (t.id // 2048) = pm.vec_rg
    WHERE pm.pure_in_seg < pm.pairs_in_seg * 2
      AND (t.id %% 8) != 3
      AND (t.id %% 4) = 1
)
WHERE (side = 0 AND rn_sh <= 31)
   OR (side = 1 AND rn_sh <= 32);

DROP TABLE IF EXISTS %s;
CREATE TABLE %s AS
SELECT
    t.id,
    t.s,
    t.comp_id,
    t.sel_h1_conc,
    t.sel_h1_spread,
    t.sel_h3_unif,
    t.sel_h3_clust,
    %s,
    CASE
        WHEN pm.pure_in_seg = 0 AND %s THEN 1::UINTEGER
        WHEN pm.pure_in_seg > 0 AND %s THEN 1::UINTEGER
        ELSE 1000::UINTEGER
    END AS sel_thr_31_prior_first,
    CASE
        WHEN pm.pure_in_seg = (pm.pure_vecs - 1) AND %s THEN 1::UINTEGER
        WHEN pm.pure_in_seg >= 0 AND pm.pure_in_seg < (pm.pure_vecs - 1) AND %s THEN 1::UINTEGER
        ELSE 1000::UINTEGER
    END AS sel_thr_31_prior_last,
    CASE
        WHEN ps.id IS NOT NULL OR pa.a_id IS NOT NULL THEN 1::UINTEGER
        ELSE 1000::UINTEGER
    END AS sel_pair_32_32,
    CASE
        WHEN ps.id IS NOT NULL OR pb.b_id IS NOT NULL THEN 1::UINTEGER
        ELSE 1000::UINTEGER
    END AS sel_pair_31_33
FROM %s t
LEFT JOIN _pure_vec_map pm
  ON (t.id // 2048) = pm.vec_rg
LEFT JOIN _pair_matched pa
  ON t.id = pa.a_id
LEFT JOIN _pair_matched pb
  ON t.id = pb.b_id
LEFT JOIN _pair_shared ps
  ON t.id = ps.id
ORDER BY t.id;
""" % (
        seg_values,
        max_pure - 1,
        src_table,
        src_table,
        out_table,
        out_table,
        thr_col_sql,
        cond_64, cond_31,
        cond_64, cond_31,
        src_table,
    )


def finalize_e05_sparse_table(
    binary: str,
    db_path: str,
    base_table: str = "_e05_sp_base",
    out_table: str = "e05_sparse_eligible",
    thr_specs: Optional[List[Tuple[str, int, int]]] = None,
) -> None:
    """
    Phase 2 for e05_sparse_eligible (full build):
      1. Pairs H3 (sel_h3_unif, sel_h3_clust) per physical segment [seg_start, seg_end)
         into intermediate table `_e05_sp_h3`.
      2. Aligns ALL Block D selectors strictly to pure single-segment full RowGroup
         2048-row vectors (`vec_rg = id // 2048` where `seg_start <= vec_rg*2048` and
         `(vec_rg+1)*2048 <= seg_end`).
    """
    segs = inspect_table_storage(binary, db_path, base_table, "s", use_segment_info=True)
    seg_ranges = get_cumulative_segment_ranges(segs)
    specs = thr_specs if thr_specs is not None else THR_SPECS
    seg_meta_rows, total_pure_vecs, max_pure = compute_pure_rg_vector_meta(seg_ranges, specs)

    log("Finalizing %s across %d physical segments (%d pure RG 2048-row vectors)..." % (
        out_table, len(seg_meta_rows), total_pure_vecs
    ))

    seg_values = ", ".join(
        "(%d::INTEGER, %d::BIGINT, %d::BIGINT)" % (idx, st, en) for idx, st, en, *_ in seg_meta_rows
    )

    h3_sql = """
SET threads = 1;
SET memory_limit = '64GB';
CREATE TEMP TABLE _sp_segs(seg_idx INTEGER, seg_start BIGINT, seg_end BIGINT);
INSERT INTO _sp_segs VALUES %s;

CREATE TEMP TABLE _tagged AS
SELECT
    b.id,
    b.s,
    b.local_id,
    b.sel_h1_conc,
    b.sel_h1_spread,
    sg.seg_idx,
    sg.seg_start,
    sg.seg_end
FROM %s b
ASOF JOIN _sp_segs sg
  ON b.id >= sg.seg_start;

CREATE TEMP TABLE _h3_unif_rows AS
SELECT
    seg_idx,
    id,
    s,
    ROW_NUMBER() OVER (PARTITION BY seg_idx, s ORDER BY id) AS occ
FROM _tagged
WHERE id >= seg_start + 2048
  AND (id %% 128) = 2;

CREATE TEMP TABLE _h3_clust_cands AS
SELECT
    seg_idx,
    id,
    s,
    ROW_NUMBER() OVER (PARTITION BY seg_idx, s ORDER BY id) AS occ
FROM _tagged
WHERE id < seg_start + 2048
  AND (id %% 8) = 3
  AND (id %% 512) != 3;

CREATE TEMP TABLE _h3_matched AS
SELECT
    u.id AS u_id,
    c.id AS c_id,
    CAST(ROW_NUMBER() OVER (ORDER BY u.id) AS UINTEGER) AS pair_comp_id
FROM _h3_unif_rows u
JOIN _h3_clust_cands c
  ON u.seg_idx = c.seg_idx AND u.s = c.s AND u.occ = c.occ;

DROP TABLE IF EXISTS _e05_sp_h3;
CREATE TABLE _e05_sp_h3 AS
SELECT
    t.id,
    t.s,
    COALESCE(
        hu.pair_comp_id + 1000000::UINTEGER,
        hc.pair_comp_id + 1000000::UINTEGER,
        CAST(t.local_id AS UINTEGER)
    ) AS comp_id,
    t.sel_h1_conc,
    t.sel_h1_spread,
    CASE WHEN hu.u_id IS NOT NULL THEN 1::UINTEGER ELSE 1000::UINTEGER END AS sel_h3_unif,
    CASE WHEN hc.c_id IS NOT NULL THEN 1::UINTEGER ELSE 1000::UINTEGER END AS sel_h3_clust
FROM _tagged t
LEFT JOIN _h3_matched hu ON t.id = hu.u_id
LEFT JOIN _h3_matched hc ON t.id = hc.c_id
ORDER BY t.id;

DROP TABLE IF EXISTS %s;
""" % (seg_values, base_table, base_table)
    run_duckdb_sql(binary, db_path, h3_sql)

    blockd_sql = build_pure_rg_blockd_sql("_e05_sp_h3", out_table, seg_meta_rows, total_pure_vecs, max_pure, specs)
    blockd_sql += "\nDROP TABLE IF EXISTS _e05_sp_h3;\nCHECKPOINT;\n"
    run_duckdb_sql(binary, db_path, blockd_sql)



def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--duckdb", type=Path, required=True, help="Pinned upstream DuckDB CLI")
    parser.add_argument("--output", type=Path, required=True, help="Destination for the generated control DB")
    args = parser.parse_args()
    duckdb = args.duckdb.resolve(strict=True)
    output = args.output.absolute()
    if output.exists() or output.is_symlink():
        parser.error(f"{output} already exists")
    output.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix=".e05-control-", dir=output.parent) as temp:
        db = str(Path(temp) / output.name)
        run_duckdb_sql(str(duckdb), db, build_e05_sparse_base_sql("_e05_sp_base"))
        finalize_e05_sparse_table(str(duckdb), db)
        result = run_duckdb_sql(
            str(duckdb), db,
            "SELECT count(*) AS n, CAST(sum(ascii(substr(s,40,1))+ascii(substr(s,120,1))) AS BIGINT) AS payload_sum "
            "FROM e05_sparse_eligible WHERE sel_pair_31_33=1;",
            readonly=True, json_output=True,
        )
        if parse_duckdb_json(result) != [{"n": 1006848, "payload_sum": 142197562}]:
            raise RuntimeError(f"Unexpected fixed-(31,33) control result: {result.strip()}")
        os.link(db, output)
    print(f"Prepared {output}")


if __name__ == "__main__":
    main()
