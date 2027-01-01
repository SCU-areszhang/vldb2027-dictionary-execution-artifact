#!/usr/bin/env python3
"""
Data & Trace Engineer (B1-M2): Deterministic Batch 1 Dataset Generation & Verification
for E00-Full v1 (E01 + E02 + E05 + E10 infra).

Generates under /dev/shm/vldb_paper/full_v1/ (with canonical Parquet persisted under
/root/phase0_memsnap/vldb_paper/full_v1/data/parquet/):
  1. e05_ctrl.duckdb:
     - e05_high_reuse     (84,049,920 rows, 684 segments x 122,880, rho_seg > 8, 100% DICT_FSST)
     - e05_sparse_eligible(84,049,920 rows, 125B strings, rho_seg <= 8, 100% DICT_FSST)
     Each table carries paired deterministic selector columns on a SINGLE shared physical table,
     aligned strictly to actual physical CompressedSegment boundaries from pragma_storage_info:
       * Unique key `id` (`id == rowid`, zero duplicate keys) + companion `comp_id`
       * H1 Global-Multiset-Controlled: sel_h1_conc, sel_h1_spread
         (identical count(*), sum(bytes), global NDV, AND entire global (comp_id, s)
          value multiset & frequency distribution == 0 diff via FULL OUTER JOIN)
       * H3 Exact Per-Segment Complete-Tuple Multiset-Preserving:
         sel_h3_unif, sel_h3_clust (and dense_unif/dense_clust on e05_high_reuse)
         (identical per-segment (comp_id, s -> count) multiset == 0 diff)
       * Source-Branch 31/32/33 Threshold & Causal Matched Pair (vector_count == 2048):
         sel_thr_{31,32,33,128,512,1024} (identical M = 1,047,552)
         sel_thr_1, sel_thr_1_dense      (identical M = 32,768)
         sel_thr_8, sel_thr_8_dense, sel_thr_32_m262k (identical M = 262,144)
         sel_thr_31_prior_first, sel_thr_31_prior_last (identical M, dict unbuilt vs prior-built)
         sel_pair_32_32 vs sel_pair_31_33 (paired consecutive full 2048-row vectors inside the
         same physical segment: 32+32 vs 31+33 with identical M, bytes, and (comp_id, s) multiset)
  2. TPC-H SF30 & SF1 cross-version datasets:
     - tpch_sf30_v69.duckdb (bdceff3c, VERSION_NUMBER=69, DICT_FSST verified)
     - tpch_sf30_v64.duckdb (slm_vanilla_rel, VERSION_NUMBER=64, DICTIONARY/FSST logged)
     - tpch_sf30_bdceff3c_v110.duckdb (bdceff3c with STORAGE_VERSION 'v1.1.0')
     - tpch_sf1_v69.duckdb, tpch_sf1_v64.duckdb (SF=1 equivalence slice)
     - Canonical Parquet for all 8 TPC-H tables (SF30 & SF1) under full_v1/data/parquet/
  3. Immutable E10 manifests/data_manifest.json & manifests/data_sha256.txt.
"""

import argparse
import hashlib
import json
import os
import subprocess
import sys
import time
from typing import Any, Dict, List, Optional, Tuple

FULL_V1_ROOT = "/root/phase0_memsnap/vldb_paper/full_v1"
SHM_DIR = "/dev/shm/vldb_paper/full_v1"
DATA_DIR = os.path.join(FULL_V1_ROOT, "data")
PARQUET_SF30_DIR = os.path.join(DATA_DIR, "parquet", "sf30")
PARQUET_SF1_DIR = os.path.join(DATA_DIR, "parquet", "sf1")
LOGS_DIR = os.path.join(FULL_V1_ROOT, "logs")
MANIFESTS_DIR = os.path.join(FULL_V1_ROOT, "manifests")

E05_DB = os.path.join(SHM_DIR, "e05_ctrl.duckdb")
TPCH_SF30_V69_DB = os.path.join(SHM_DIR, "tpch_sf30_v69.duckdb")
TPCH_SF30_V64_DB = os.path.join(SHM_DIR, "tpch_sf30_v64.duckdb")
TPCH_SF30_V110_DB = os.path.join(SHM_DIR, "tpch_sf30_bdceff3c_v110.duckdb")
TPCH_SF1_V69_DB = os.path.join(SHM_DIR, "tpch_sf1_v69.duckdb")
TPCH_SF1_V64_DB = os.path.join(SHM_DIR, "tpch_sf1_v64.duckdb")
TPCH_SF30_V64_SLM_DB = os.path.join(SHM_DIR, "tpch_sf30_v64_slm.duckdb")
TPCH_SF1_V64_SLM_DB = os.path.join(SHM_DIR, "tpch_sf1_v64_slm.duckdb")
SLM_TPCH_TABLES = ["lineitem", "orders", "part"]

TPCH_TABLES = [
    "lineitem",
    "orders",
    "part",
    "partsupp",
    "supplier",
    "customer",
    "nation",
    "region",
]

# 684 RowGroups = 57 * 12 RowGroups = 84,049,920 rows = 41,040 vectors of 2,048 rows.
# Guarantees >= 33,792 full 2,048-row physical-segment vectors even in e05_sparse_eligible
# (where ~5,400 segments lose at most 1 partial tail vector each, leaving ~35,500 full vectors).
# Also 684 % 6 == 0 (684 * 4 = 2,736 global H1 dict IDs in e05_high_reuse),
# and 12 * 122,880 = 1,474,560 = 90 * 16,384 (exact super-window epoch alignment).
E05_ROW_GROUPS = 684
E05_RG_ROWS = 122_880
E05_VEC_ROWS = 2_048
E05_TOTAL_ROWS = E05_ROW_GROUPS * E05_RG_ROWS  # 84,049,920
E05_TOTAL_VECS = E05_TOTAL_ROWS // E05_VEC_ROWS  # 41,040
E05_EPOCH_ROWS = 16_384
E05_EPOCHS_PER_SUPERWIN = 90
E05_SUPERWIN_ROWS = E05_EPOCH_ROWS * E05_EPOCHS_PER_SUPERWIN  # 1,474,560

THR_M_MAIN = 1_047_552
THR_M_1 = 32_768
THR_M_8 = 262_144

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


def log(msg: str) -> None:
    ts = time.strftime("%Y-%m-%d %H:%M:%S")
    line = "[%s] %s" % (ts, msg)
    print(line, flush=True)
    try:
        os.makedirs(LOGS_DIR, exist_ok=True)
        with open(os.path.join(LOGS_DIR, "data_gen.log"), "a") as lf:
            lf.write(line + "\n")
    except Exception:
        pass


def ensure_dirs() -> None:
    for d in [SHM_DIR, DATA_DIR, PARQUET_SF30_DIR, PARQUET_SF1_DIR, LOGS_DIR, MANIFESTS_DIR]:
        os.makedirs(d, exist_ok=True)


def get_fs_stats(path: str) -> Dict[str, Any]:
    st = os.statvfs(path)
    total_bytes = st.f_blocks * st.f_frsize
    avail_bytes = st.f_bavail * st.f_frsize
    free_pct = (100.0 * avail_bytes / total_bytes) if total_bytes > 0 else 0.0
    return {
        "path": path,
        "total_gib": round(total_bytes / (1024.0 ** 3), 2),
        "avail_gib": round(avail_bytes / (1024.0 ** 3), 2),
        "avail_pct": round(free_pct, 2),
    }


def dir_size_bytes(path: str) -> int:
    total = 0
    if not os.path.exists(path):
        return 0
    for root, _, files in os.walk(path):
        for fn in files:
            fp = os.path.join(root, fn)
            if os.path.isfile(fp):
                total += os.path.getsize(fp)
    return total


def check_headroom(min_shm_pct: float = 30.0, min_shm_gib: float = 75.0, min_root_gib: float = 180.0) -> Dict[str, Any]:
    shm = get_fs_stats(SHM_DIR if os.path.exists(SHM_DIR) else "/dev/shm")
    root_fs = get_fs_stats(FULL_V1_ROOT if os.path.exists(FULL_V1_ROOT) else "/")
    data_gib = round(dir_size_bytes(DATA_DIR) / (1024.0 ** 3), 3)

    if shm["avail_pct"] < min_shm_pct or shm["avail_gib"] < min_shm_gib:
        raise RuntimeError(
            "/dev/shm headroom insufficient: %.2f%% (%.2f GiB) free; require >= %.1f%% and >= %.1f GiB"
            % (shm["avail_pct"], shm["avail_gib"], min_shm_pct, min_shm_gib)
        )
    if root_fs["avail_gib"] < min_root_gib:
        raise RuntimeError(
            "/root filesystem headroom insufficient: %.2f GiB free; require >= %.1f GiB"
            % (root_fs["avail_gib"], min_root_gib)
        )
    if data_gib > 200.0:
        raise RuntimeError("full_v1/data exceeds 200 GiB budget (currently %.3f GiB)" % data_gib)

    info = {"shm": shm, "root": root_fs, "data_dir_gib": data_gib}
    log("Headroom check OK: /dev/shm=%.2f GiB (%.1f%% free), /=%.2f GiB free, data=%.3f GiB" % (
        shm["avail_gib"], shm["avail_pct"], root_fs["avail_gib"], data_gib
    ))
    return info


def load_build_manifest() -> Dict[str, Any]:
    bm_path = os.path.join(MANIFESTS_DIR, "build_manifest.json")
    if os.path.exists(bm_path):
        with open(bm_path, "r") as f:
            return json.load(f)
    return {}


def resolve_duckdb_binary(
    override_path: Optional[str],
    manifest_keys: List[str],
    candidate_paths: List[str],
    label: str,
) -> str:
    if override_path:
        if not (os.path.isfile(override_path) and os.access(override_path, os.X_OK)):
            raise FileNotFoundError("Provided %s binary not executable: %s" % (label, override_path))
        return override_path

    bm = load_build_manifest()
    bins = bm.get("binaries", bm.get("builds", {}))
    if isinstance(bins, dict):
        for k in manifest_keys:
            entry = bins.get(k)
            if isinstance(entry, dict):
                p = entry.get("binary_path") or entry.get("path")
                if p and os.path.isfile(p) and os.access(p, os.X_OK):
                    return p
            elif isinstance(entry, str) and os.path.isfile(entry) and os.access(entry, os.X_OK):
                return entry

    for p in candidate_paths:
        if os.path.isfile(p) and os.access(p, os.X_OK):
            return p

    raise FileNotFoundError("Could not locate executable %s binary; tried manifest keys %s and %s" % (
        label, manifest_keys, candidate_paths
    ))


def resolve_binaries(args: argparse.Namespace) -> Tuple[str, str]:
    bdceff3c_bin = resolve_duckdb_binary(
        args.bdceff3c_bin,
        ["duckdb_bdceff3c_rel", "bdceff3c_rel"],
        [
            os.path.join(FULL_V1_ROOT, "builds/duckdb_bdceff3c_rel/duckdb"),
            os.path.join(FULL_V1_ROOT, "builds/duckdb_bdceff3c_rel/build/release/duckdb"),
        ],
        "duckdb_bdceff3c_rel",
    )
    slm_bin = resolve_duckdb_binary(
        args.slm_bin,
        ["slm_repaired_rel", "slm_vanilla_rel", "slm_rel", "slm_duckdb_rel"],
        [
            os.path.join(FULL_V1_ROOT, "builds/slm_repaired_rel/duckdb"),
            os.path.join(FULL_V1_ROOT, "builds/slm_vanilla_rel/duckdb"),
            os.path.join(FULL_V1_ROOT, "builds/slm_vanilla_rel/build/release/duckdb"),
            os.path.join(FULL_V1_ROOT, "builds/slm_duckdb_rel/duckdb"),
        ],
        "slm_vanilla_rel",
    )
    return bdceff3c_bin, slm_bin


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


def remove_duckdb_files(db_path: str) -> None:
    for p in [db_path, db_path + ".wal", db_path + ".tmp"]:
        if os.path.exists(p):
            os.remove(p)


def sha256_file(path: str) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        while True:
            chunk = f.read(4 * 1024 * 1024)
            if not chunk:
                break
            h.update(chunk)
    return h.hexdigest()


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


def build_e05_high_reuse_sql(num_rows: int = E05_TOTAL_ROWS, thr_specs: Optional[List[Tuple[str, int, int]]] = None) -> str:
    if num_rows % E05_RG_ROWS != 0:
        raise ValueError("num_rows=%d must be a multiple of %d" % (num_rows, E05_RG_ROWS))
    num_rgs = num_rows // E05_RG_ROWS
    h1_pool = num_rgs * 4  # exact 4 dict IDs per segment -> global multiplicity = 120 (=1) / 960 (<=8)
    total_vecs = num_rows // E05_VEC_ROWS
    specs = thr_specs if thr_specs is not None else THR_SPECS

    thr_cols = ",\n    ".join(
        "%s AS %s" % (thr_select_sql("vec_global", "r_vec", k, act, total_vecs), col)
        for col, k, act in specs
    )
    cond_31 = thr_row_cond_sql("r_vec", 31)
    cond_64 = thr_row_cond_sql("r_vec", 64)
    prior_first = (
        "CASE WHEN (vec_in_seg = 0 AND %s) OR (vec_in_seg > 0 AND %s) "
        "THEN 1::UINTEGER ELSE 1000::UINTEGER END AS sel_thr_31_prior_first"
    ) % (cond_64, cond_31)
    prior_last = (
        "CASE WHEN (vec_in_seg = 59 AND %s) OR (vec_in_seg < 59 AND %s) "
        "THEN 1::UINTEGER ELSE 1000::UINTEGER END AS sel_thr_31_prior_last"
    ) % (cond_64, cond_31)

    # Causal (32, 32) vs (31, 33) matched-total-survivor pair across consecutive full vectors (2*p, 2*p+1).
    # 31 shared rows in even vec + 32 shared rows in odd vec (r_mod32 == 11, slot_64 < 31/32),
    # plus 1 swap row at r_vec == 6 (dict_id = 77, comp_id = 777777): in even vec for (32,32), in odd vec for (31,33).
    pair_32_32 = (
        "CASE WHEN ((vec_in_seg % 2) = 0 AND ((r_mod32 = 11 AND slot_64 < 31) OR r_vec = 6)) "
        "OR ((vec_in_seg % 2) = 1 AND (r_mod32 = 11 AND slot_64 < 32)) "
        "THEN 1::UINTEGER ELSE 1000::UINTEGER END AS sel_pair_32_32"
    )
    pair_31_33 = (
        "CASE WHEN ((vec_in_seg % 2) = 0 AND (r_mod32 = 11 AND slot_64 < 31)) "
        "OR ((vec_in_seg % 2) = 1 AND ((r_mod32 = 11 AND slot_64 < 32) OR r_vec = 6)) "
        "THEN 1::UINTEGER ELSE 1000::UINTEGER END AS sel_pair_31_33"
    )

    return """
SET threads = 1;
SET memory_limit = '64GB';
DROP TABLE IF EXISTS e05_high_reuse;
CREATE TABLE e05_high_reuse AS
WITH coords AS (
    SELECT
        CAST(i AS UINTEGER) AS id,
        CAST(i // %d AS BIGINT) AS seg,
        CAST(i %% %d AS BIGINT) AS r_seg,
        CAST(i // %d AS BIGINT) AS vec_global,
        CAST((i %% %d) // %d AS BIGINT) AS vec_in_seg,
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
                CAST(((seg * 4) + ((slot_64 // 8) %% 4)) %% %d AS UINTEGER)
            WHEN r_mod32 = 1 AND (slot_64 %% 8) = 0 THEN
                CAST((seg * 4 + (vec_in_seg * 8 + (slot_64 // 8))) %% %d AS UINTEGER)
            WHEN r_mod32 = 1 THEN
                CAST((seg * 4 + (vec_in_seg * 56 + ((slot_64 // 8) * 7 + (slot_64 %% 8) - 1))) %% %d AS UINTEGER)
            WHEN r_mod32 = 2 AND (slot_64 %% 4) = 0 THEN
                CAST((seg * 137 + (vec_in_seg * 16 + (r_vec // 128)) * 7) %% 3000 AS UINTEGER)
            WHEN vec_in_seg IN (0, 1) AND r_vec < 1920 AND (r_vec %% 4) = 3 THEN
                CAST((seg * 137 + (vec_in_seg * 480 + (r_vec // 4)) * 7) %% 3000 AS UINTEGER)
            WHEN r_mod32 = 4 THEN
                CAST((seg * 211 + (vec_in_seg * 64 + slot_64) * 11) %% 3000 AS UINTEGER)
            WHEN vec_in_seg IN (2, 3, 4, 5) AND r_vec < 1920 AND r_mod32 >= 16 THEN
                CAST((seg * 211 + ((vec_in_seg - 2) * 960 + slot_64 * 16 + (r_mod32 - 16)) * 11) %% 3000 AS UINTEGER)
            WHEN r_vec = 6 THEN
                77::UINTEGER
            ELSE
                CAST((r_seg + seg * 17) %% 3000 AS UINTEGER)
        END AS dict_id,
        CASE
            WHEN r_mod32 = 2 AND (slot_64 %% 4) = 0 THEN
                CAST(100000 + (vec_in_seg * 16 + (r_vec // 128)) AS UINTEGER)
            WHEN vec_in_seg IN (0, 1) AND r_vec < 1920 AND (r_vec %% 4) = 3 THEN
                CAST(100000 + (vec_in_seg * 480 + (r_vec // 4)) AS UINTEGER)
            WHEN r_mod32 = 4 THEN
                CAST(200000 + (vec_in_seg * 64 + slot_64) AS UINTEGER)
            WHEN vec_in_seg IN (2, 3, 4, 5) AND r_vec < 1920 AND r_mod32 >= 16 THEN
                CAST(200000 + ((vec_in_seg - 2) * 960 + slot_64 * 16 + (r_mod32 - 16)) AS UINTEGER)
            WHEN r_vec = 6 THEN
                777777::UINTEGER
            WHEN r_mod32 = 11 THEN
                CAST(300000 + (vec_in_seg * 64 + slot_64) AS UINTEGER)
            ELSE
                NULL::UINTEGER
        END AS fixed_comp_id
    FROM coords
)
SELECT
    id,
    printf(
        'vldb27_eab_full1_hr_dictionary_%%04x_%%09x',
        dict_id,
        CAST((hash(dict_id) & 68719476735) AS UBIGINT)
    ) AS s,
    COALESCE(fixed_comp_id, CAST(dict_id AS UINTEGER)) AS comp_id,
    CASE WHEN r_mod32 = 0 THEN CAST((slot_64 %% 8) + 1 AS UINTEGER) ELSE 1000::UINTEGER END AS sel_h1_conc,
    CASE WHEN r_mod32 = 1 THEN CAST((slot_64 %% 8) + 1 AS UINTEGER) ELSE 1000::UINTEGER END AS sel_h1_spread,
    CASE WHEN r_mod32 = 2 AND (slot_64 %% 4) = 0 THEN 1::UINTEGER ELSE 1000::UINTEGER END AS sel_h3_unif,
    CASE WHEN vec_in_seg IN (0, 1) AND r_vec < 1920 AND (r_vec %% 4) = 3 THEN 1::UINTEGER ELSE 1000::UINTEGER END AS sel_h3_clust,
    CASE WHEN r_mod32 = 4 THEN 1::UINTEGER ELSE 1000::UINTEGER END AS sel_h3_dense_unif,
    CASE WHEN vec_in_seg IN (2, 3, 4, 5) AND r_vec < 1920 AND r_mod32 >= 16 THEN 1::UINTEGER ELSE 1000::UINTEGER END AS sel_h3_dense_clust,
    %s,
    %s,
    %s,
    %s,
    %s
FROM assigned;
CHECKPOINT;
""" % (
        E05_RG_ROWS,
        E05_RG_ROWS,
        E05_VEC_ROWS,
        E05_RG_ROWS, E05_VEC_ROWS,
        E05_VEC_ROWS,
        E05_VEC_ROWS,
        E05_VEC_ROWS,
        num_rows,
        h1_pool, h1_pool, h1_pool,
        thr_cols,
        prior_first,
        prior_last,
        pair_32_32,
        pair_31_33,
    )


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


def resolve_diag_binary(override_path: Optional[str] = None) -> str:
    return resolve_duckdb_binary(
        override_path,
        ["duckdb_bdceff3c_diag", "bdceff3c_diag"],
        [
            os.path.join(FULL_V1_ROOT, "builds/duckdb_bdceff3c_diag/duckdb"),
            os.path.join(FULL_V1_ROOT, "builds/duckdb_bdceff3c_diag/build/release/duckdb"),
        ],
        "duckdb_bdceff3c_diag",
    )


def run_blockd_diag_sanity(diag_bin: str, db_path: str = E05_DB) -> Dict[str, Any]:
    """
    Sanity probe via duckdb_bdceff3c_diag (DUCKDB_FULLV1_DIAG=1) on all Block D
    e05_sparse_eligible selectors verifying zero cross-segment / partial-vector leaks.
    """
    log("Running duckdb_bdceff3c_diag Block D sanity probe on %s..." % db_path)
    cols = [col for col, _, _ in THR_SPECS] + [
        "sel_thr_31_prior_first",
        "sel_thr_31_prior_last",
        "sel_pair_32_32",
        "sel_pair_31_33",
    ]
    results: Dict[str, Any] = {}
    for col in cols:
        sql = (
            "SET threads = 8;\n"
            "SELECT count(*), sum(ascii(substr(s, 40, 1)) + ascii(substr(s, 120, 1))) "
            "FROM e05_sparse_eligible WHERE %s = 1;\n" % col
        )
        out = run_duckdb_sql(
            diag_bin, db_path, sql, readonly=True, extra_env={"DUCKDB_FULLV1_DIAG": "1"}, include_stderr=True
        )
        diag_obj = None
        for ln in out.splitlines():
            if "FULLV1_DIAG_JSON:" in ln:
                diag_obj = json.loads(ln.split("FULLV1_DIAG_JSON:", 1)[1])
                break
        if diag_obj is None:
            raise AssertionError("Missing FULLV1_DIAG_JSON output for %s" % col)

        compact = {
            "table_scan_tuples_scanned": int(diag_obj["table_scan_tuples_scanned"]),
            "dict_fsst_select_calls": int(diag_obj["dict_fsst_select_calls"]),
            "ensure_dict_builds": int(diag_obj["ensure_dict_builds"]),
            "prefer_sparse_eval_calls": int(diag_obj["prefer_sparse_eval_calls"]),
            "prefer_sparse_true_cnt": int(diag_obj["prefer_sparse_true_cnt"]),
            "prefer_sparse_false_cnt": int(diag_obj["prefer_sparse_false_cnt"]),
            "prefer_sparse_select_hits": int(diag_obj["prefer_sparse_select_hits"]),
            "prefer_sparse_vec2048_cnt": int(diag_obj["prefer_sparse_vec2048_cnt"]),
            "prefer_sparse_vec_lt2048_cnt": int(diag_obj["prefer_sparse_vec_lt2048_cnt"]),
            "select_vector_multi_segment_calls": int(diag_obj["select_vector_multi_segment_calls"]),
            "segment_split_codec_calls": int(diag_obj["segment_split_codec_calls"]),
        }
        if compact["select_vector_multi_segment_calls"] != 0:
            raise AssertionError("Diag %s leaked select_vector_multi_segment_calls=%d" % (col, compact["select_vector_multi_segment_calls"]))
        if compact["prefer_sparse_vec_lt2048_cnt"] != 0:
            raise AssertionError("Diag %s leaked prefer_sparse_vec_lt2048_cnt=%d" % (col, compact["prefer_sparse_vec_lt2048_cnt"]))
        results[col] = compact

    # Specific causal assertions
    if results["sel_thr_31"]["ensure_dict_builds"] != 0 or results["sel_thr_31"]["prefer_sparse_select_hits"] != 33792:
        raise AssertionError("Diag sel_thr_31 failed: %s" % results["sel_thr_31"])
    if results["sel_thr_32"]["ensure_dict_builds"] != 0 or results["sel_thr_32"]["prefer_sparse_select_hits"] != 32736:
        raise AssertionError("Diag sel_thr_32 failed: %s" % results["sel_thr_32"])
    if results["sel_thr_33"]["ensure_dict_builds"] != 5472 or results["sel_thr_33"]["prefer_sparse_select_hits"] != 0 or results["sel_thr_33"]["prefer_sparse_true_cnt"] != 0:
        raise AssertionError("Diag sel_thr_33 failed: %s" % results["sel_thr_33"])
    if results["sel_pair_32_32"]["ensure_dict_builds"] != 0 or results["sel_pair_32_32"]["prefer_sparse_false_cnt"] != 0 or results["sel_pair_32_32"]["prefer_sparse_select_hits"] != 31464:
        raise AssertionError("Diag sel_pair_32_32 failed: %s" % results["sel_pair_32_32"])
    if results["sel_pair_31_33"]["ensure_dict_builds"] != 5472:
        raise AssertionError("Diag sel_pair_31_33 failed: %s" % results["sel_pair_31_33"])
    if results["sel_thr_31_prior_first"]["ensure_dict_builds"] != 5472 or results["sel_thr_31_prior_first"]["prefer_sparse_select_hits"] != 0:
        raise AssertionError("Diag sel_thr_31_prior_first failed: %s" % results["sel_thr_31_prior_first"])
    if results["sel_thr_31_prior_last"]["ensure_dict_builds"] != 5472 or results["sel_thr_31_prior_last"]["prefer_sparse_select_hits"] <= 0:
        raise AssertionError("Diag sel_thr_31_prior_last failed: %s" % results["sel_thr_31_prior_last"])

    out_path = os.path.join(LOGS_DIR, "data_blockd_diag_sanity.json")
    with open(out_path, "w") as f:
        json.dump(results, f, indent=2)
    log("duckdb_bdceff3c_diag Block D sanity probe PASSED (%s)!" % out_path)
    return results


def update_e05_sparse_blockd_only(bdceff3c_bin: str, diag_bin: str) -> Dict[str, Any]:
    """
    Incremental update of Block D columns on e05_sparse_eligible inside e05_ctrl.duckdb,
    preserving s, comp_id, sel_h1_*, sel_h3_*, and e05_high_reuse 100% untouched.
    """
    check_headroom()
    if not os.path.exists(E05_DB):
        raise FileNotFoundError("Missing %s for --update-blockd-only" % E05_DB)

    log("Snapshotting pre-update e05_ctrl.duckdb state...")
    pre_segs = inspect_table_storage(bdceff3c_bin, E05_DB, "e05_sparse_eligible", "s", use_segment_info=True)
    pre_hr_digest = parse_duckdb_json(run_duckdb_sql(
        bdceff3c_bin, E05_DB,
        "SET threads = 64; SELECT COUNT(*)::BIGINT AS cnt, SUM(id::BIGINT)::HUGEINT AS sid, SUM(comp_id::BIGINT)::HUGEINT AS scid, "
        "BIT_XOR(hash(id, s, comp_id, sel_h1_conc, sel_h1_spread, sel_h3_unif, sel_h3_clust, sel_h3_dense_unif, sel_h3_dense_clust, sel_thr_31, sel_pair_32_32))::UBIGINT AS xh "
        "FROM e05_high_reuse;",
        readonly=True, json_output=True
    ))[0]
    pre_sp_digest = parse_duckdb_json(run_duckdb_sql(
        bdceff3c_bin, E05_DB,
        "SET threads = 64; SELECT COUNT(*)::BIGINT AS cnt, SUM(id::BIGINT)::HUGEINT AS sid, SUM(comp_id::BIGINT)::HUGEINT AS scid, "
        "BIT_XOR(hash(id, s, comp_id, sel_h1_conc, sel_h1_spread, sel_h3_unif, sel_h3_clust))::UBIGINT AS xh "
        "FROM e05_sparse_eligible;",
        readonly=True, json_output=True
    ))[0]

    seg_ranges = get_cumulative_segment_ranges(pre_segs)
    seg_meta_rows, total_pure_vecs, max_pure = compute_pure_rg_vector_meta(seg_ranges, THR_SPECS)
    expected_pairs = sum(row[6] for row in seg_meta_rows)
    log("Updating e05_sparse_eligible Block D across %d segments (%d pure RG vecs, %d pure pairs)..." % (
        len(seg_meta_rows), total_pure_vecs, expected_pairs
    ))

    t0 = time.time()
    sql = build_pure_rg_blockd_sql("e05_sparse_eligible", "_e05_sp_updated", seg_meta_rows, total_pure_vecs, max_pure, THR_SPECS)
    sql += """
DROP TABLE e05_sparse_eligible;
ALTER TABLE _e05_sp_updated RENAME TO e05_sparse_eligible;
CHECKPOINT;
"""
    run_duckdb_sql(bdceff3c_bin, E05_DB, sql, timeout=7200)
    dt = round(time.time() - t0, 3)
    log("Updated e05_sparse_eligible Block D in %.2fs" % dt)

    # Verify zero drift on s segments, e05_high_reuse, and preserved e05_sparse_eligible columns
    post_segs = inspect_table_storage(bdceff3c_bin, E05_DB, "e05_sparse_eligible", "s", use_segment_info=True)
    if len(post_segs) != len(pre_segs):
        raise AssertionError("Segment count changed: pre=%d vs post=%d" % (len(pre_segs), len(post_segs)))
    for i, (a, b) in enumerate(zip(pre_segs, post_segs)):
        for k in ("row_group_id", "segment_id", "start", "count", "compression", "segment_info"):
            if a.get(k) != b.get(k):
                raise AssertionError("Segment %d %s drifted: pre=%s post=%s" % (i, k, a.get(k), b.get(k)))

    post_hr_digest = parse_duckdb_json(run_duckdb_sql(
        bdceff3c_bin, E05_DB,
        "SET threads = 64; SELECT COUNT(*)::BIGINT AS cnt, SUM(id::BIGINT)::HUGEINT AS sid, SUM(comp_id::BIGINT)::HUGEINT AS scid, "
        "BIT_XOR(hash(id, s, comp_id, sel_h1_conc, sel_h1_spread, sel_h3_unif, sel_h3_clust, sel_h3_dense_unif, sel_h3_dense_clust, sel_thr_31, sel_pair_32_32))::UBIGINT AS xh "
        "FROM e05_high_reuse;",
        readonly=True, json_output=True
    ))[0]
    if post_hr_digest != pre_hr_digest:
        raise AssertionError("e05_high_reuse changed during Block D update: pre=%s post=%s" % (pre_hr_digest, post_hr_digest))

    post_sp_digest = parse_duckdb_json(run_duckdb_sql(
        bdceff3c_bin, E05_DB,
        "SET threads = 64; SELECT COUNT(*)::BIGINT AS cnt, SUM(id::BIGINT)::HUGEINT AS sid, SUM(comp_id::BIGINT)::HUGEINT AS scid, "
        "BIT_XOR(hash(id, s, comp_id, sel_h1_conc, sel_h1_spread, sel_h3_unif, sel_h3_clust))::UBIGINT AS xh "
        "FROM e05_sparse_eligible;",
        readonly=True, json_output=True
    ))[0]
    if post_sp_digest != pre_sp_digest:
        raise AssertionError("e05_sparse_eligible preserved columns changed: pre=%s post=%s" % (pre_sp_digest, post_sp_digest))

    log("Verified 0 segment drift and 0 digest drift on preserved e05_high_reuse & e05_sparse_eligible columns!")
    e05_report = verify_e05_invariants(bdceff3c_bin, E05_DB)
    diag_report = run_blockd_diag_sanity(diag_bin, E05_DB)
    return {"blockd_update_sec": dt, "e05_report": e05_report, "diag_sanity": diag_report}


def verify_dict_fsst_gate(
    binary: str,
    db_path: str,
    table_name: str,
    column_name: str,
    min_rho: Optional[float] = None,
    max_rho: Optional[float] = None,
    min_dict_count: int = 512,
    require_non_inlined: bool = True,
) -> Dict[str, Any]:
    rows = inspect_table_storage(binary, db_path, table_name, column_name, use_segment_info=True)
    if not rows:
        raise AssertionError("No storage segments found for %s.%s in %s" % (table_name, column_name, db_path))

    seg_ranges = get_cumulative_segment_ranges(rows)
    values_sql = ", ".join("(%d, %d::BIGINT, %d::BIGINT)" % (idx, st, en) for idx, (st, en) in enumerate(seg_ranges))
    sql_dist = """
SET threads = 64;
WITH segs(seg_idx, seg_start, seg_end) AS (VALUES %s),
tagged AS (
    SELECT
        s.seg_idx,
        t.%s AS val,
        octet_length(CAST(t.%s AS BLOB)) AS slen
    FROM %s t
    ASOF JOIN segs s
      ON t.rowid >= s.seg_start
    WHERE t.rowid < s.seg_end
)
SELECT
    seg_idx,
    COUNT(DISTINCT val) AS uniq_cnt,
    MAX(slen) AS max_len
FROM tagged
GROUP BY seg_idx
ORDER BY seg_idx;
""" % (values_sql, column_name, column_name, table_name)
    dist_rows = parse_duckdb_json(run_duckdb_sql(binary, db_path, sql_dist, readonly=True, json_output=True))
    seg_distincts = {int(dr["seg_idx"]): int(dr["uniq_cnt"]) for dr in dist_rows}
    seg_max_lens = {int(dr["seg_idx"]): int(dr["max_len"]) for dr in dist_rows}

    failures: List[str] = []
    rhos: List[float] = []
    counts: List[int] = []
    dict_counts: List[int] = []
    max_lens: List[int] = []

    for idx, r in enumerate(rows):
        comp = str(r.get("compression", ""))
        seg_info_str = str(r.get("segment_info", ""))
        cnt = int(r["count"])
        uniq = seg_distincts.get(idx, 0)
        dcount = uniq + 1
        rho = float(cnt) / float(dcount) if dcount > 0 else 999999.0
        max_len = seg_max_lens.get(idx, 0)

        counts.append(cnt)
        dict_counts.append(dcount)
        rhos.append(rho)
        max_lens.append(max_len)

        if comp != "DICT_FSST":
            failures.append("seg %d (start=%s, count=%d): compression=%s != DICT_FSST" % (idx, r["start"], cnt, comp))
        if "DICT_FSST" not in seg_info_str:
            failures.append("seg %d (start=%s, count=%d): internal mode fell back (%s)" % (idx, r["start"], cnt, seg_info_str))
        if require_non_inlined and max_len <= 12:
            failures.append("seg %d: max_octet_len=%d <= 12 (inlined)" % (idx, max_len))
        if dcount < min_dict_count:
            failures.append("seg %d: dict_count=%d < min_dict_count=%d" % (idx, dcount, min_dict_count))
        if min_rho is not None and rho < min_rho:
            failures.append("seg %d: rho_seg=%.3f < min_rho=%.3f (cnt=%d, dict_count=%d)" % (idx, rho, min_rho, cnt, dcount))
        if max_rho is not None and rho > max_rho:
            failures.append("seg %d: rho_seg=%.3f > max_rho=%.3f (cnt=%d, dict_count=%d)" % (idx, rho, max_rho, cnt, dcount))

    summary = {
        "table": table_name,
        "column": column_name,
        "num_segments": len(rows),
        "total_rows": sum(counts),
        "min_seg_rows": min(counts),
        "max_seg_rows": max(counts),
        "min_dict_count": min(dict_counts),
        "max_dict_count": max(dict_counts),
        "min_rho_seg": round(min(rhos), 3),
        "max_rho_seg": round(max(rhos), 3),
        "min_max_string_bytes": min(max_lens),
        "max_max_string_bytes": max(max_lens),
        "failures_count": len(failures),
        "sample_failures": failures[:10],
    }
    if failures:
        raise AssertionError(
            "FAIL-FAST pragma_storage_info gate failed for %s.%s:\n%s"
            % (table_name, column_name, json.dumps(summary, indent=2))
        )
    return summary


def verify_e05_table_invariants(
    binary: str,
    db_path: str,
    tbl: str,
    thr_specs: List[Tuple[str, int, int]],
    is_high_reuse: bool,
) -> Dict[str, Any]:
    segs = inspect_table_storage(binary, db_path, tbl, "s", use_segment_info=True)
    seg_ranges = get_cumulative_segment_ranges(segs)
    if is_high_reuse:
        for idx, (st, en) in enumerate(seg_ranges):
            if (st % E05_VEC_ROWS) != 0 or (en - st) != E05_RG_ROWS:
                raise AssertionError(
                    "High-reuse segment %d not aligned to %d: [%d, %d)" % (idx, E05_RG_ROWS, st, en)
                )

    seg_values_sql = ", ".join("(%d, %d::BIGINT, %d::BIGINT)" % (idx, st, en) for idx, (st, en) in enumerate(seg_ranges))
    tbl_rep: Dict[str, Any] = {}

    # 1. Selector key uniqueness (id == rowid, zero duplicates)
    uniq_sql = """
SET threads = 64;
SELECT
    COUNT(*) AS n,
    COUNT(DISTINCT id) AS d_id,
    SUM(CASE WHEN id != rowid THEN 1 ELSE 0 END) AS bad_rowid
FROM %s;
""" % tbl
    uq = parse_duckdb_json(run_duckdb_sql(binary, db_path, uniq_sql, readonly=True, json_output=True))[0]
    if int(uq["n"]) != int(uq["d_id"]) or int(uq["bad_rowid"]) != 0 or int(uq["n"]) <= 0:
        raise AssertionError("Key uniqueness failed for %s: %s" % (tbl, uq))
    tbl_rep["key_uniqueness"] = {"rows": int(uq["n"]), "distinct_ids": int(uq["d_id"]), "id_eq_rowid_mismatches": 0}

    # 2. H1 Global Value Multiset & Frequency Distribution Exact Parity (FULL OUTER JOIN across all rows)
    h1_pairs = [("sel_h1_conc = 1", "sel_h1_spread = 1", "h1_05"), ("sel_h1_conc <= 8", "sel_h1_spread <= 8", "h1_50")]
    h1_rep: Dict[str, Any] = {}
    for pred_c, pred_s, label in h1_pairs:
        h1_sql = """
SET threads = 64;
WITH segs(seg_idx, seg_start, seg_end) AS (VALUES %s),
mc AS (
    SELECT comp_id, s, COUNT(*) AS cnt
    FROM %s WHERE %s GROUP BY comp_id, s
),
ms AS (
    SELECT comp_id, s, COUNT(*) AS cnt
    FROM %s WHERE %s GROUP BY comp_id, s
),
gdiff AS (
    SELECT COUNT(*) AS diff_cnt
    FROM mc FULL OUTER JOIN ms ON mc.comp_id = ms.comp_id AND mc.s = ms.s
    WHERE COALESCE(mc.cnt, 0) != COALESCE(ms.cnt, 0)
),
sc AS (
    SELECT COUNT(*) AS m, SUM(octet_length(CAST(s AS BLOB))) AS b, COUNT(DISTINCT s) AS g_ndv
    FROM %s WHERE %s
),
ss AS (
    SELECT COUNT(*) AS m, SUM(octet_length(CAST(s AS BLOB))) AS b, COUNT(DISTINCT s) AS g_ndv
    FROM %s WHERE %s
),
uc AS (
    SELECT AVG(u) AS mean_u_seg, MAX(u) AS max_u_seg
    FROM (
        SELECT sg.seg_idx, COUNT(DISTINCT t.s) AS u
        FROM %s t ASOF JOIN segs sg ON t.rowid >= sg.seg_start
        WHERE t.rowid < sg.seg_end AND (%s)
        GROUP BY sg.seg_idx
    )
),
us AS (
    SELECT AVG(u) AS mean_u_seg, MAX(u) AS max_u_seg
    FROM (
        SELECT sg.seg_idx, COUNT(DISTINCT t.s) AS u
        FROM %s t ASOF JOIN segs sg ON t.rowid >= sg.seg_start
        WHERE t.rowid < sg.seg_end AND (%s)
        GROUP BY sg.seg_idx
    )
)
SELECT
    gdiff.diff_cnt AS global_multiset_diff,
    sc.m AS conc_m, sc.b AS conc_b, sc.g_ndv AS conc_ndv, uc.mean_u_seg AS conc_mean_u_seg, uc.max_u_seg AS conc_max_u_seg,
    ss.m AS spread_m, ss.b AS spread_b, ss.g_ndv AS spread_ndv, us.mean_u_seg AS spread_mean_u_seg, us.max_u_seg AS spread_max_u_seg
FROM gdiff, sc, ss, uc, us;
""" % (seg_values_sql, tbl, pred_c, tbl, pred_s, tbl, pred_c, tbl, pred_s, tbl, pred_c, tbl, pred_s)
        r = parse_duckdb_json(run_duckdb_sql(binary, db_path, h1_sql, readonly=True, json_output=True))[0]
        if int(r["global_multiset_diff"]) != 0:
            raise AssertionError("H1 global (comp_id, s) multiset diff != 0 in %s (%s): %s" % (tbl, label, r))
        if int(r["conc_m"]) != int(r["spread_m"]) or int(r["conc_b"]) != int(r["spread_b"]) or int(r["conc_ndv"]) != int(r["spread_ndv"]):
            raise AssertionError("H1 M/bytes/NDV mismatch in %s (%s): %s" % (tbl, label, r))
        if float(r["conc_mean_u_seg"]) >= float(r["spread_mean_u_seg"]):
            raise AssertionError("H1 per-segment NDV did not separate in %s (%s): %s" % (tbl, label, r))
        h1_rep[label] = {
            "global_multiset_diff": 0,
            "M": int(r["conc_m"]),
            "bytes": int(r["conc_b"]),
            "global_ndv": int(r["conc_ndv"]),
            "conc_mean_u_seg": round(float(r["conc_mean_u_seg"]), 2),
            "conc_max_u_seg": int(r["conc_max_u_seg"]),
            "spread_mean_u_seg": round(float(r["spread_mean_u_seg"]), 2),
            "spread_max_u_seg": int(r["spread_max_u_seg"]),
        }
    tbl_rep["h1"] = h1_rep

    # 3. H3 Exact Per-Segment Complete-Tuple (comp_id, s) Multiset Equality
    h3_pairs = [("sel_h3_unif", "sel_h3_clust")]
    if is_high_reuse:
        h3_pairs.append(("sel_h3_dense_unif", "sel_h3_dense_clust"))
    h3_rep: Dict[str, Any] = {}
    for col_u, col_c in h3_pairs:
        h3_sql = """
SET threads = 64;
WITH segs(seg_idx, seg_start, seg_end) AS (VALUES %s),
mu AS (
    SELECT sg.seg_idx, t.comp_id, t.s, COUNT(*) AS cnt
    FROM %s t ASOF JOIN segs sg ON t.rowid >= sg.seg_start
    WHERE t.rowid < sg.seg_end AND t.%s = 1
    GROUP BY sg.seg_idx, t.comp_id, t.s
),
mc AS (
    SELECT sg.seg_idx, t.comp_id, t.s, COUNT(*) AS cnt
    FROM %s t ASOF JOIN segs sg ON t.rowid >= sg.seg_start
    WHERE t.rowid < sg.seg_end AND t.%s = 1
    GROUP BY sg.seg_idx, t.comp_id, t.s
),
diffs AS (
    SELECT COUNT(*) AS diff_cnt
    FROM mu FULL OUTER JOIN mc ON mu.seg_idx = mc.seg_idx AND mu.comp_id = mc.comp_id AND mu.s = mc.s
    WHERE COALESCE(mu.cnt, 0) != COALESCE(mc.cnt, 0)
),
vec_u AS (
    SELECT COUNT(*) AS n_vecs, MIN(vc) AS min_v, MAX(vc) AS max_v, SUM(vc) AS m, SUM(vb) AS b
    FROM (
        SELECT sg.seg_idx, (t.rowid - sg.seg_start) // 2048 AS vid, COUNT(*) AS vc, SUM(octet_length(CAST(t.s AS BLOB))) AS vb
        FROM %s t ASOF JOIN segs sg ON t.rowid >= sg.seg_start
        WHERE t.rowid < sg.seg_end AND t.%s = 1
        GROUP BY sg.seg_idx, vid
    )
),
vec_c AS (
    SELECT COUNT(*) AS n_vecs, MIN(vc) AS min_v, MAX(vc) AS max_v, SUM(vc) AS m, SUM(vb) AS b
    FROM (
        SELECT sg.seg_idx, (t.rowid - sg.seg_start) // 2048 AS vid, COUNT(*) AS vc, SUM(octet_length(CAST(t.s AS BLOB))) AS vb
        FROM %s t ASOF JOIN segs sg ON t.rowid >= sg.seg_start
        WHERE t.rowid < sg.seg_end AND t.%s = 1
        GROUP BY sg.seg_idx, vid
    )
)
SELECT
    diffs.diff_cnt AS per_seg_tuple_multiset_diff,
    vec_u.n_vecs AS u_vecs, vec_u.min_v AS u_min_v, vec_u.max_v AS u_max_v, vec_u.m AS u_m, vec_u.b AS u_b,
    vec_c.n_vecs AS c_vecs, vec_c.min_v AS c_min_v, vec_c.max_v AS c_max_v, vec_c.m AS c_m, vec_c.b AS c_b
FROM diffs, vec_u, vec_c;
""" % (seg_values_sql, tbl, col_u, tbl, col_c, tbl, col_u, tbl, col_c)
        r3 = parse_duckdb_json(run_duckdb_sql(binary, db_path, h3_sql, readonly=True, json_output=True))[0]
        if int(r3["per_seg_tuple_multiset_diff"]) != 0:
            raise AssertionError("H3 per-segment (comp_id, s) multiset diff != 0 in %s (%s vs %s): %s" % (
                tbl, col_u, col_c, r3
            ))
        if int(r3["u_m"]) != int(r3["c_m"]) or int(r3["u_b"]) != int(r3["c_b"]) or int(r3["u_m"]) <= 0:
            raise AssertionError("H3 M/bytes mismatch in %s (%s vs %s): %s" % (tbl, col_u, col_c, r3))
        h3_rep["%s_vs_%s" % (col_u, col_c)] = {
            "per_segment_tuple_multiset_diff": 0,
            "M": int(r3["u_m"]),
            "bytes": int(r3["u_b"]),
            "unif_active_vecs": int(r3["u_vecs"]),
            "unif_vec_range": [int(r3["u_min_v"]), int(r3["u_max_v"])],
            "clust_active_vecs": int(r3["c_vecs"]),
            "clust_vec_range": [int(r3["c_min_v"]), int(r3["c_max_v"])],
        }
    tbl_rep["h3"] = h3_rep

    # 4. Pure Single-Segment RowGroup-Grid Threshold Matrix (t.rowid // 2048 strictly inside [seg_start, seg_end))
    thr_cols_all = [col for col, _, _ in thr_specs] + [
        "sel_thr_31_prior_first",
        "sel_thr_31_prior_last",
        "sel_pair_32_32",
        "sel_pair_31_33",
    ]
    thr_unions = []
    for c in thr_cols_all:
        thr_unions.append("""
SELECT '%s' AS col,
       COUNT(*) AS n_vecs,
       MIN(vc) AS min_v,
       MAX(vc) AS max_v,
       SUM(vc) AS m,
       SUM(vb) AS b,
       COALESCE(SUM(bad_bounds), 0) AS cross_seg_rows,
       SUM(CASE WHEN bad_bounds > 0 THEN 1 ELSE 0 END) AS partial_vecs,
       SUM(CASE WHEN vc = 31 THEN 1 ELSE 0 END) AS cnt_31,
       SUM(CASE WHEN vc = 33 THEN 1 ELSE 0 END) AS cnt_33,
       SUM(CASE WHEN vc = 64 THEN 1 ELSE 0 END) AS cnt_64
FROM (
    SELECT (t.rowid // 2048) AS vid,
           COUNT(*) AS vc,
           SUM(octet_length(CAST(t.s AS BLOB))) AS vb,
           SUM(CASE WHEN NOT (sg.seg_start <= (t.rowid // 2048) * 2048 AND ((t.rowid // 2048) + 1) * 2048 <= sg.seg_end) THEN 1 ELSE 0 END) AS bad_bounds
    FROM %s t ASOF JOIN segs sg ON t.rowid >= sg.seg_start
    WHERE t.rowid < sg.seg_end AND t.%s = 1
    GROUP BY vid
)
""" % (c, tbl, c))
    thr_sql = "SET threads = 64;\nWITH segs(seg_idx, seg_start, seg_end) AS (VALUES %s)\n" % seg_values_sql
    thr_sql += "\nUNION ALL\n".join(thr_unions) + ";"
    thr_rows = parse_duckdb_json(run_duckdb_sql(binary, db_path, thr_sql, readonly=True, json_output=True))
    thr_by_col = {
        r["col"]: {
            "active_vecs": int(r["n_vecs"]),
            "min_per_vec": int(r["min_v"]),
            "max_per_vec": int(r["max_v"]),
            "M": int(r["m"]),
            "bytes": int(r["b"]),
            "cross_seg_rows": int(r["cross_seg_rows"]),
            "partial_vecs": int(r["partial_vecs"]),
            "cnt_31": int(r["cnt_31"]),
            "cnt_33": int(r["cnt_33"]),
            "cnt_64": int(r["cnt_64"]),
        }
        for r in thr_rows
    }

    for col, k, act in thr_specs:
        got = thr_by_col[col]
        if got["partial_vecs"] != 0 or got["cross_seg_rows"] != 0:
            raise AssertionError("Threshold %s.%s leaked cross-segment RG vectors: %s" % (tbl, col, got))
        if got["active_vecs"] != act or got["min_per_vec"] != k or got["max_per_vec"] != k or got["M"] != k * act:
            raise AssertionError("Threshold invariant failed for %s.%s: expected k=%d, act=%d, got=%s" % (
                tbl, col, k, act, got
            ))

    if thr_specs is THR_SPECS:
        main_m = {thr_by_col[c]["M"] for c in ["sel_thr_31", "sel_thr_32", "sel_thr_33", "sel_thr_128", "sel_thr_512", "sel_thr_1024"]}
        main_b = {thr_by_col[c]["bytes"] for c in ["sel_thr_31", "sel_thr_32", "sel_thr_33", "sel_thr_128", "sel_thr_512", "sel_thr_1024"]}
        if main_m != {THR_M_MAIN} or len(main_b) != 1:
            raise AssertionError("Threshold M/bytes mismatch across 31/32/33/128/512/1024 in %s" % tbl)
        if thr_by_col["sel_thr_1"]["M"] != thr_by_col["sel_thr_1_dense"]["M"] or thr_by_col["sel_thr_1"]["M"] != THR_M_1:
            raise AssertionError("sel_thr_1 vs dense M mismatch in %s" % tbl)
        if not (thr_by_col["sel_thr_8"]["M"] == thr_by_col["sel_thr_8_dense"]["M"] == thr_by_col["sel_thr_32_m262k"]["M"] == THR_M_8):
            raise AssertionError("sel_thr_8 vs dense vs 32_m262k M mismatch in %s" % tbl)

    pf, pl = thr_by_col["sel_thr_31_prior_first"], thr_by_col["sel_thr_31_prior_last"]
    if (
        pf["partial_vecs"] != 0 or pl["partial_vecs"] != 0
        or pf["cross_seg_rows"] != 0 or pl["cross_seg_rows"] != 0
        or pf["M"] != pl["M"] or pf["bytes"] != pl["bytes"]
        or pf["min_per_vec"] != 31 or pf["max_per_vec"] != 64
        or pf["cnt_31"] + pf["cnt_64"] != pf["active_vecs"]
        or pl["cnt_31"] + pl["cnt_64"] != pl["active_vecs"]
    ):
        raise AssertionError("Prior-first vs prior-last invariant failed in %s: %s vs %s" % (tbl, pf, pl))

    # 5. Causal (32, 32) vs (31, 33) Matched Pair Verification
    p32 = thr_by_col["sel_pair_32_32"]
    p31 = thr_by_col["sel_pair_31_33"]
    if p32["partial_vecs"] != 0 or p31["partial_vecs"] != 0 or p32["cross_seg_rows"] != 0 or p31["cross_seg_rows"] != 0:
        raise AssertionError("Pair 32_32/31_33 leaked cross-segment RG vectors in %s: %s vs %s" % (tbl, p32, p31))
    if p32["min_per_vec"] != 32 or p32["max_per_vec"] != 32 or p31["min_per_vec"] != 31 or p31["max_per_vec"] != 33:
        raise AssertionError("Pair 32_32/31_33 per-vector counts invalid in %s: %s vs %s" % (tbl, p32, p31))
    if p31["cnt_31"] <= 0 or p31["cnt_31"] != p31["cnt_33"] or (p31["cnt_31"] + p31["cnt_33"]) != p31["active_vecs"]:
        raise AssertionError("Pair 31_33 split counts invalid in %s: %s" % (tbl, p31))
    if p32["M"] != p31["M"] or p32["bytes"] != p31["bytes"] or p32["active_vecs"] != p31["active_vecs"]:
        raise AssertionError("Pair 32_32/31_33 M/bytes/vecs mismatch in %s: %s vs %s" % (tbl, p32, p31))

    pair_sql = """
SET threads = 64;
WITH segs(seg_idx, seg_start, seg_end) AS (VALUES %s),
m32 AS (
    SELECT sg.seg_idx, t.comp_id, t.s, COUNT(*) AS cnt
    FROM %s t ASOF JOIN segs sg ON t.rowid >= sg.seg_start
    WHERE t.rowid < sg.seg_end AND t.sel_pair_32_32 = 1
    GROUP BY sg.seg_idx, t.comp_id, t.s
),
m31 AS (
    SELECT sg.seg_idx, t.comp_id, t.s, COUNT(*) AS cnt
    FROM %s t ASOF JOIN segs sg ON t.rowid >= sg.seg_start
    WHERE t.rowid < sg.seg_end AND t.sel_pair_31_33 = 1
    GROUP BY sg.seg_idx, t.comp_id, t.s
)
SELECT COUNT(*) AS diff_cnt
FROM m32 FULL OUTER JOIN m31 ON m32.seg_idx = m31.seg_idx AND m32.comp_id = m31.comp_id AND m32.s = m31.s
WHERE COALESCE(m32.cnt, 0) != COALESCE(m31.cnt, 0);
""" % (seg_values_sql, tbl, tbl)
    p_diff = int(parse_duckdb_json(run_duckdb_sql(binary, db_path, pair_sql, readonly=True, json_output=True))[0]["diff_cnt"])
    if p_diff != 0:
        raise AssertionError("Pair 32_32 vs 31_33 per-segment (comp_id, s) multiset diff=%d in %s" % (p_diff, tbl))

    tbl_rep["thresholds"] = thr_by_col
    tbl_rep["pair_32_32_vs_31_33_per_seg_multiset_diff"] = 0
    return tbl_rep


def verify_e05_invariants(binary: str, db_path: str = E05_DB) -> Dict[str, Any]:
    log("Running exhaustive E05 controlled dataset invariant checks on %s..." % db_path)
    report: Dict[str, Any] = {}
    report["storage_e05_high_reuse"] = verify_dict_fsst_gate(
        binary, db_path, "e05_high_reuse", "s", min_rho=30.0, min_dict_count=512
    )
    report["storage_e05_sparse_eligible"] = verify_dict_fsst_gate(
        binary, db_path, "e05_sparse_eligible", "s", max_rho=8.0, min_dict_count=512
    )
    report["e05_high_reuse"] = verify_e05_table_invariants(binary, db_path, "e05_high_reuse", THR_SPECS, is_high_reuse=True)
    report["e05_sparse_eligible"] = verify_e05_table_invariants(binary, db_path, "e05_sparse_eligible", THR_SPECS, is_high_reuse=False)

    os.makedirs(LOGS_DIR, exist_ok=True)
    inv_path = os.path.join(LOGS_DIR, "data_e05_invariants.json")
    with open(inv_path, "w") as f:
        json.dump(report, f, indent=2)
    log("All E05 controlled dataset invariants PASSED (%s)!" % inv_path)
    return report


def generate_e05_ctrl(bdceff3c_bin: str) -> Dict[str, Any]:
    check_headroom()
    log("Generating %s (e05_high_reuse + e05_sparse_eligible, %d rows each)..." % (E05_DB, E05_TOTAL_ROWS))
    remove_duckdb_files(E05_DB)

    t0 = time.time()
    run_duckdb_sql(bdceff3c_bin, E05_DB, build_e05_high_reuse_sql(E05_TOTAL_ROWS), timeout=7200)
    t_hr = time.time() - t0
    log("e05_high_reuse (%d rows) generated in %.2fs" % (E05_TOTAL_ROWS, t_hr))

    t1 = time.time()
    run_duckdb_sql(bdceff3c_bin, E05_DB, build_e05_sparse_base_sql("_e05_sp_base", E05_TOTAL_ROWS), timeout=7200)
    finalize_e05_sparse_table(bdceff3c_bin, E05_DB, "_e05_sp_base", "e05_sparse_eligible")
    t_sp = time.time() - t1
    log("e05_sparse_eligible (%d rows) generated & finalized in %.2fs" % (E05_TOTAL_ROWS, t_sp))

    return {
        "e05_high_reuse_sec": round(t_hr, 3),
        "e05_sparse_eligible_sec": round(t_sp, 3),
    }


def probe_e05(bdceff3c_bin: str) -> None:
    """
    Fast small-scale probe verifying BOTH e05_high_reuse (12 RGs = 1,474,560 rows)
    and e05_sparse_eligible (1 super-window = 1,474,560 rows) across ALL invariants:
    100% DICT_FSST, key uniqueness, H1 global (comp_id, s) multiset diff==0,
    H3 per-segment (comp_id, s) multiset diff==0, full 2048-row segment vector alignment,
    and (32,32) vs (31,33) matched pair diff==0.
    """
    probe_rows = 12 * E05_RG_ROWS  # 1,474,560 rows = 720 vectors (1 super-window)
    probe_thr = [
        ("sel_thr_31", 31, 528),
        ("sel_thr_32", 32, 511),
        ("sel_thr_33", 33, 496),
        ("sel_thr_1", 1, 512),
        ("sel_thr_8", 8, 512),
        ("sel_thr_128", 128, 128),
        ("sel_thr_512", 512, 32),
        ("sel_thr_1024", 1024, 16),
    ]
    probe_db = os.path.join(SHM_DIR, "_probe_e05_full.duckdb")
    remove_duckdb_files(probe_db)
    try:
        run_duckdb_sql(bdceff3c_bin, probe_db, build_e05_high_reuse_sql(probe_rows, thr_specs=probe_thr))
        run_duckdb_sql(bdceff3c_bin, probe_db, build_e05_sparse_base_sql("_e05_sp_base", probe_rows))
        finalize_e05_sparse_table(bdceff3c_bin, probe_db, "_e05_sp_base", "e05_sparse_probe", thr_specs=probe_thr)

        s_hr = verify_dict_fsst_gate(bdceff3c_bin, probe_db, "e05_high_reuse", "s", min_rho=30.0, min_dict_count=512)
        s_sp = verify_dict_fsst_gate(bdceff3c_bin, probe_db, "e05_sparse_probe", "s", max_rho=8.0, min_dict_count=512)
        inv_hr = verify_e05_table_invariants(bdceff3c_bin, probe_db, "e05_high_reuse", probe_thr, is_high_reuse=True)
        inv_sp = verify_e05_table_invariants(bdceff3c_bin, probe_db, "e05_sparse_probe", probe_thr, is_high_reuse=False)
        print("PROBE_RESULT:", json.dumps({
            "storage_hr": s_hr,
            "storage_sp": s_sp,
            "h1_hr": inv_hr["h1"],
            "h1_sp": inv_sp["h1"],
            "h3_hr": inv_hr["h3"],
            "h3_sp": inv_sp["h3"],
            "pair_hr_diff": inv_hr["pair_32_32_vs_31_33_per_seg_multiset_diff"],
            "pair_sp_diff": inv_sp["pair_32_32_vs_31_33_per_seg_multiset_diff"],
        }, indent=2))
    finally:
        remove_duckdb_files(probe_db)


def export_tpch_parquet(bdceff3c_bin: str, db_path: str, out_dir: str) -> float:
    os.makedirs(out_dir, exist_ok=True)
    t0 = time.time()
    stmts = ["SET threads = 1;"]
    for tbl in TPCH_TABLES:
        stmts.append("COPY %s TO '%s/%s.parquet' (FORMAT PARQUET);" % (tbl, out_dir, tbl))
    run_duckdb_sql(bdceff3c_bin, db_path, "\n".join(stmts) + "\n", readonly=True, timeout=3600)
    dt = time.time() - t0
    log("Exported %d TPC-H Parquet tables to %s in %.2fs" % (len(TPCH_TABLES), out_dir, dt))
    return round(dt, 3)


def load_tpch_from_parquet(binary: str, db_path: str, parquet_dir: str, mem_limit: str = "64GB") -> float:
    remove_duckdb_files(db_path)
    t0 = time.time()
    stmts = ["SET threads = 1;", "SET memory_limit = '%s';" % mem_limit]
    for tbl in TPCH_TABLES:
        pq = os.path.join(parquet_dir, "%s.parquet" % tbl)
        if not os.path.exists(pq):
            raise FileNotFoundError("Missing canonical Parquet file: %s" % pq)
        stmts.append("CREATE TABLE %s AS SELECT * FROM read_parquet('%s');" % (tbl, pq))
    stmts.append("CHECKPOINT;")
    run_duckdb_sql(binary, db_path, "\n".join(stmts) + "\n", timeout=7200)
    dt = time.time() - t0
    log("Loaded %s from %s in %.2fs" % (db_path, parquet_dir, dt))
    return round(dt, 3)


def generate_v110_from_v69(bdceff3c_bin: str, v69_db: str, v110_db: str, mem_limit: str = "64GB") -> float:
    remove_duckdb_files(v110_db)
    t0 = time.time()
    stmts = [
        "SET threads = 1;",
        "SET memory_limit = '%s';" % mem_limit,
        "ATTACH '%s' AS src (READ_ONLY);" % v69_db,
        "ATTACH '%s' AS v110 (STORAGE_VERSION 'v1.1.0');" % v110_db,
    ]
    for tbl in TPCH_TABLES:
        stmts.append("CREATE TABLE v110.%s AS SELECT * FROM src.%s;" % (tbl, tbl))
    stmts.append("CHECKPOINT v110;")
    run_duckdb_sql(bdceff3c_bin, ":memory:", "\n".join(stmts) + "\n", readonly=False, timeout=7200)
    dt = round(time.time() - t0, 3)
    log("Generated %s (STORAGE_VERSION v1.1.0) in %.2fs" % (v110_db, dt))
    return dt


def generate_tpch_suite(
    bdceff3c_bin: str,
    slm_bin: str,
    sf: int,
    include_v110: bool = False,
    skip_dbgen: bool = False,
) -> Dict[str, Any]:
    check_headroom()
    if sf == 30:
        v69_db = TPCH_SF30_V69_DB
        v64_db = TPCH_SF30_V64_DB
        v110_db = TPCH_SF30_V110_DB
        pq_dir = PARQUET_SF30_DIR
        mem_limit = "64GB"
    elif sf == 1:
        v69_db = TPCH_SF1_V69_DB
        v64_db = TPCH_SF1_V64_DB
        v110_db = None
        pq_dir = PARQUET_SF1_DIR
        mem_limit = "16GB"
    else:
        raise ValueError("Unsupported SF=%s" % sf)

    timings: Dict[str, Any] = {}
    all_pq_exist = all(os.path.exists(os.path.join(pq_dir, "%s.parquet" % t)) for t in TPCH_TABLES)

    if skip_dbgen and os.path.exists(v69_db) and all_pq_exist:
        log("Reusing existing %s and %s (--skip-dbgen)" % (v69_db, pq_dir))
    else:
        remove_duckdb_files(v69_db)
        t0 = time.time()
        sql = "SET threads = 1;\nSET memory_limit = '%s';\nCALL dbgen(sf=%d);\nCHECKPOINT;\n" % (mem_limit, sf)
        run_duckdb_sql(bdceff3c_bin, v69_db, sql, timeout=7200)
        timings["sf%d_v69_dbgen_sec" % sf] = round(time.time() - t0, 3)
        log("Generated %s (dbgen sf=%d) in %.2fs" % (v69_db, sf, timings["sf%d_v69_dbgen_sec" % sf]))
        timings["sf%d_parquet_export_sec" % sf] = export_tpch_parquet(bdceff3c_bin, v69_db, pq_dir)

    timings["sf%d_v64_load_sec" % sf] = load_tpch_from_parquet(slm_bin, v64_db, pq_dir, mem_limit=mem_limit)

    if include_v110 and v110_db is not None:
        timings["sf%d_v110_load_sec" % sf] = generate_v110_from_v69(bdceff3c_bin, v69_db, v110_db, mem_limit=mem_limit)

    return timings


def summarize_storage_cols(binary: str, db_path: str, use_segment_info: bool) -> Dict[str, Any]:
    targets = [
        ("lineitem", ["l_comment", "l_shipinstruct", "l_shipmode", "l_returnflag", "l_linestatus"]),
        ("orders", ["o_clerk", "o_comment", "o_orderpriority", "o_orderstatus"]),
        ("part", ["p_name", "p_mfgr", "p_brand", "p_type", "p_container", "p_comment"]),
        ("customer", ["c_name", "c_address", "c_phone", "c_mktsegment", "c_comment"]),
        ("supplier", ["s_name", "s_address", "s_phone", "s_comment"]),
    ]
    out: Dict[str, Any] = {}
    for tbl, cols in targets:
        out[tbl] = {}
        for col in cols:
            segs = inspect_table_storage(binary, db_path, tbl, col, use_segment_info=use_segment_info)
            comp_hist: Dict[str, int] = {}
            mode_hist: Dict[str, int] = {}
            for s in segs:
                c = str(s.get("compression", ""))
                comp_hist[c] = comp_hist.get(c, 0) + 1
                if use_segment_info:
                    si = str(s.get("segment_info", ""))
                    key = si.split(":")[0] if ":" in si else si
                    mode_hist[key] = mode_hist.get(key, 0) + 1
            out[tbl][col] = {
                "segments": len(segs),
                "total_rows": sum(int(s["count"]) for s in segs),
                "compression_hist": comp_hist,
            }
            if use_segment_info:
                out[tbl][col]["segment_info_keys"] = mode_hist
    return out


def generate_tpch_v64_slm(bdceff3c_bin: str, slm_bin: str) -> Tuple[Dict[str, Any], Dict[str, Any]]:
    check_headroom()
    timings: Dict[str, Any] = {}
    slm_report: Dict[str, Any] = {}

    for sf_label, db_slm, db69, pq_dir, mem_limit in [
        ("sf1", TPCH_SF1_V64_SLM_DB, TPCH_SF1_V69_DB, PARQUET_SF1_DIR, "16GB"),
        ("sf30", TPCH_SF30_V64_SLM_DB, TPCH_SF30_V69_DB, PARQUET_SF30_DIR, "64GB"),
    ]:
        remove_duckdb_files(db_slm)
        t0 = time.time()
        stmts = ["SET threads = 1;", "SET memory_limit = '%s';" % mem_limit]
        for tbl in SLM_TPCH_TABLES:
            pq = os.path.join(pq_dir, "%s.parquet" % tbl)
            if not os.path.exists(pq):
                raise FileNotFoundError("Missing canonical Parquet: %s" % pq)
            stmts.append(
                "CREATE TABLE %s AS SELECT (row_number() OVER () - 1)::BIGINT AS rowid, * FROM read_parquet('%s');"
                % (tbl, pq)
            )
        stmts.append("CHECKPOINT;")
        run_duckdb_sql(slm_bin, db_slm, "\n".join(stmts) + "\n", timeout=7200)
        dt = round(time.time() - t0, 3)
        timings["%s_v64_slm_load_sec" % sf_label] = dt
        log("Loaded %s (with physical rowid) in %.2fs" % (db_slm, dt))

        # Verify exact row & string byte parity vs v69 + physical rowid uniqueness [0..N-1]
        parity_sql = "\nUNION ALL\n".join([
            "SELECT 'lineitem' AS tbl, COUNT(*) AS cnt, SUM(octet_length(CAST(l_comment AS BLOB))) AS sbytes FROM lineitem",
            "SELECT 'orders', COUNT(*), SUM(octet_length(CAST(o_comment AS BLOB))) FROM orders",
            "SELECT 'part', COUNT(*), SUM(octet_length(CAST(p_name AS BLOB))) FROM part",
        ]) + "\nORDER BY tbl;"
        r69 = parse_duckdb_json(run_duckdb_sql(bdceff3c_bin, db69, parity_sql, readonly=True, json_output=True))
        r_slm = parse_duckdb_json(run_duckdb_sql(slm_bin, db_slm, parity_sql, readonly=True, json_output=True))
        if r69 != r_slm:
            raise AssertionError("%s v64_slm parity mismatch vs v69: v69=%s slm=%s" % (sf_label, r69, r_slm))

        rowid_sql = "\nUNION ALL\n".join([
            "SELECT '%s' AS tbl, COUNT(*) AS cnt, COUNT(DISTINCT rowid) AS d_rid, MIN(rowid) AS min_rid, MAX(rowid) AS max_rid FROM %s" % (t, t)
            for t in SLM_TPCH_TABLES
        ]) + "\nORDER BY tbl;"
        rid_rows = parse_duckdb_json(run_duckdb_sql(slm_bin, db_slm, rowid_sql, readonly=True, json_output=True))
        for rr in rid_rows:
            cnt = int(rr["cnt"])
            if int(rr["d_rid"]) != cnt or int(rr["min_rid"]) != 0 or int(rr["max_rid"]) != cnt - 1:
                raise AssertionError("%s v64_slm physical rowid check failed: %s" % (sf_label, rr))

        # Inspect pragma_storage_info (DICTIONARY/FSST) for lineitem, orders, part
        slm_storage: Dict[str, Any] = {}
        for tbl, cols in [
            ("lineitem", ["rowid", "l_comment", "l_shipinstruct", "l_shipmode", "l_returnflag", "l_linestatus"]),
            ("orders", ["rowid", "o_clerk", "o_comment", "o_orderpriority", "o_orderstatus"]),
            ("part", ["rowid", "p_name", "p_mfgr", "p_brand", "p_type", "p_container", "p_comment"]),
        ]:
            slm_storage[tbl] = {}
            for col in cols:
                q_si = (
                    "SELECT segment_type, compression, COUNT(*) AS segs, SUM(count) AS rows "
                    "FROM pragma_storage_info('%s') WHERE column_name = '%s' AND segment_type != 'VALIDITY' "
                    "GROUP BY segment_type, compression ORDER BY compression;"
                ) % (tbl, col)
                si_rows = parse_duckdb_json(run_duckdb_sql(slm_bin, db_slm, q_si, readonly=True, json_output=True))
                slm_storage[tbl][col] = si_rows

        slm_report[sf_label] = {
            "db_path": db_slm,
            "parity_vs_v69": "exact_match",
            "table_stats": r_slm,
            "rowid_checks": rid_rows,
            "storage_info": slm_storage,
        }

    # SF=1 TabSeparated differential check vs v69
    sf1_diff_q = (
        ".mode tabs\n"
        ".nullvalue \\N\n"
        "SELECT l_orderkey, l_partkey, l_suppkey, l_linenumber, l_returnflag, l_shipmode, l_comment "
        "FROM lineitem WHERE l_orderkey % 100 = 7 ORDER BY l_orderkey, l_linenumber;\n"
    )
    out69 = run_duckdb_sql(bdceff3c_bin, TPCH_SF1_V69_DB, sf1_diff_q, readonly=True)
    out_slm = run_duckdb_sql(slm_bin, TPCH_SF1_V64_SLM_DB, sf1_diff_q, readonly=True)
    if out69 != out_slm:
        raise AssertionError("SF=1 TabSeparated differential check failed between v69 and v64_slm!")
    slm_report["sf1_sample_tuple_diff"] = 0

    with open(os.path.join(LOGS_DIR, "data_slm_storage_info.json"), "w") as f:
        json.dump(slm_report, f, indent=2)
    check_headroom()
    log("TPC-H v64_slm (physical rowid) generation & verification PASSED!")
    return timings, slm_report


def verify_tpch_cross_version(bdceff3c_bin: str, slm_bin: str, include_v110: bool = False) -> Dict[str, Any]:
    log("Verifying TPC-H SF30 & SF1 cross-version storage & exact tuple parity...")
    report: Dict[str, Any] = {}

    for sf_label, db69, db64, db110 in [
        ("sf30", TPCH_SF30_V69_DB, TPCH_SF30_V64_DB, TPCH_SF30_V110_DB if include_v110 else None),
        ("sf1", TPCH_SF1_V69_DB, TPCH_SF1_V64_DB, None),
    ]:
        parity_sql = "\nUNION ALL\n".join(
            [
                "SELECT 'lineitem' AS tbl, COUNT(*) AS cnt, SUM(octet_length(CAST(l_comment AS BLOB))) AS sbytes FROM lineitem",
                "SELECT 'orders', COUNT(*), SUM(octet_length(CAST(o_comment AS BLOB))) FROM orders",
                "SELECT 'part', COUNT(*), SUM(octet_length(CAST(p_name AS BLOB))) FROM part",
                "SELECT 'partsupp', COUNT(*), SUM(octet_length(CAST(ps_comment AS BLOB))) FROM partsupp",
                "SELECT 'supplier', COUNT(*), SUM(octet_length(CAST(s_comment AS BLOB))) FROM supplier",
                "SELECT 'customer', COUNT(*), SUM(octet_length(CAST(c_comment AS BLOB))) FROM customer",
                "SELECT 'nation', COUNT(*), SUM(octet_length(CAST(n_name AS BLOB))) FROM nation",
                "SELECT 'region', COUNT(*), SUM(octet_length(CAST(r_name AS BLOB))) FROM region",
            ]
        ) + "\nORDER BY tbl;"

        r69 = parse_duckdb_json(run_duckdb_sql(bdceff3c_bin, db69, parity_sql, readonly=True, json_output=True))
        r64 = parse_duckdb_json(run_duckdb_sql(slm_bin, db64, parity_sql, readonly=True, json_output=True))
        if r69 != r64:
            raise AssertionError("%s cross-version parity mismatch v69 vs v64:\nv69=%s\nv64=%s" % (sf_label, r69, r64))

        sf_rep: Dict[str, Any] = {
            "parity_v69_vs_v64": "exact_match",
            "table_stats": r69,
            "storage_v69": summarize_storage_cols(bdceff3c_bin, db69, use_segment_info=True),
            "storage_v64": summarize_storage_cols(slm_bin, db64, use_segment_info=False),
        }
        li_comp = sf_rep["storage_v69"]["lineitem"]["l_comment"]["compression_hist"]
        if list(li_comp.keys()) != ["DICT_FSST"]:
            raise AssertionError("%s v69 lineitem.l_comment not 100%% DICT_FSST: %s" % (sf_label, li_comp))

        if db110 and os.path.exists(db110):
            r110 = parse_duckdb_json(run_duckdb_sql(bdceff3c_bin, db110, parity_sql, readonly=True, json_output=True))
            if r110 != r69:
                raise AssertionError("%s v110 mismatch vs v69: %s vs %s" % (sf_label, r110, r69))
            sf_rep["parity_v69_vs_v110"] = "exact_match"
            sf_rep["storage_v110"] = summarize_storage_cols(bdceff3c_bin, db110, use_segment_info=True)

        report[sf_label] = sf_rep

    sf1_diff_q = (
        ".mode tabs\n"
        ".nullvalue \\N\n"
        "SELECT l_orderkey, l_partkey, l_suppkey, l_linenumber, l_returnflag, l_shipmode, l_comment "
        "FROM lineitem WHERE l_orderkey % 100 = 7 ORDER BY l_orderkey, l_linenumber;\n"
    )
    out69 = run_duckdb_sql(bdceff3c_bin, TPCH_SF1_V69_DB, sf1_diff_q, readonly=True)
    out64 = run_duckdb_sql(slm_bin, TPCH_SF1_V64_DB, sf1_diff_q, readonly=True)
    if out69 != out64:
        raise AssertionError("SF=1 TabSeparated differential check failed between v69 and v64!")
    report["sf1_sample_tuple_diff"] = 0

    with open(os.path.join(LOGS_DIR, "data_storage_info.json"), "w") as f:
        json.dump(report, f, indent=2)
    log("TPC-H cross-version storage & parity verification PASSED!")
    return report


def write_manifest(
    bdceff3c_bin: str,
    slm_bin: str,
    timings: Dict[str, Any],
    e05_report: Optional[Dict[str, Any]],
    tpch_report: Optional[Dict[str, Any]],
    include_v110: bool,
    tpch_slm_report: Optional[Dict[str, Any]] = None,
    blockd_diag_sanity: Optional[Dict[str, Any]] = None,
) -> None:
    log("Computing SHA-256 checksums and writing E10 data_manifest.json...")
    files_to_hash: List[str] = [os.path.abspath(__file__)]
    candidate_dbs = [E05_DB, TPCH_SF30_V69_DB, TPCH_SF30_V64_DB, TPCH_SF30_V64_SLM_DB, TPCH_SF1_V69_DB, TPCH_SF1_V64_DB, TPCH_SF1_V64_SLM_DB]
    if include_v110:
        candidate_dbs.append(TPCH_SF30_V110_DB)
    for dbp in candidate_dbs:
        if os.path.exists(dbp):
            files_to_hash.append(dbp)
    for pq_dir in [PARQUET_SF30_DIR, PARQUET_SF1_DIR]:
        for tbl in TPCH_TABLES:
            pq = os.path.join(pq_dir, "%s.parquet" % tbl)
            if os.path.exists(pq):
                files_to_hash.append(pq)

    sha_lines: List[str] = []
    file_meta: Dict[str, Dict[str, Any]] = {}
    for fp in files_to_hash:
        digest = sha256_file(fp)
        sz = os.path.getsize(fp)
        sha_lines.append("%s  %s" % (digest, fp))
        file_meta[fp] = {"sha256": digest, "bytes": sz}

    sha_path = os.path.join(MANIFESTS_DIR, "data_sha256.txt")
    with open(sha_path, "w") as f:
        f.write("\n".join(sha_lines) + "\n")

    manifest = {
        "batch": "batch1_e01_e02_e05",
        "generated_at_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "generator_script": os.path.abspath(__file__),
        "binaries_used": {
            "duckdb_bdceff3c_rel": {"path": bdceff3c_bin, "sha256": sha256_file(bdceff3c_bin)},
            "slm_v64_rel": {"path": slm_bin, "sha256": sha256_file(slm_bin)},
        },
        "databases": {
            "e05_ctrl": E05_DB,
            "tpch_sf30_v69": TPCH_SF30_V69_DB,
            "tpch_sf30_v64": TPCH_SF30_V64_DB,
            "tpch_sf30_bdceff3c_v110": TPCH_SF30_V110_DB if include_v110 else None,
            "tpch_sf30_v64_slm": TPCH_SF30_V64_SLM_DB if os.path.exists(TPCH_SF30_V64_SLM_DB) else None,
            "tpch_sf1_v69": TPCH_SF1_V69_DB,
            "tpch_sf1_v64": TPCH_SF1_V64_DB,
            "tpch_sf1_v64_slm": TPCH_SF1_V64_SLM_DB if os.path.exists(TPCH_SF1_V64_SLM_DB) else None,
        },
        "parquet_dirs": {
            "sf30": PARQUET_SF30_DIR,
            "sf1": PARQUET_SF1_DIR,
        },
        "headroom": check_headroom(),
        "timings_sec": timings,
        "e05_invariants": e05_report,
        "tpch_cross_version": tpch_report,
        "tpch_v64_slm": tpch_slm_report,
        "blockd_diag_sanity": blockd_diag_sanity,
        "files": file_meta,
    }
    manifest_path = os.path.join(MANIFESTS_DIR, "data_manifest.json")
    with open(manifest_path, "w") as f:
        json.dump(manifest, f, indent=2)
    log("Wrote %s and %s" % (manifest_path, sha_path))


def main() -> int:
    parser = argparse.ArgumentParser(description="E00-Full v1 Batch 1 Dataset Generator & Verifier")
    parser.add_argument(
        "--step",
        choices=["all", "e05", "tpch_sf30", "tpch_sf1", "tpch_v110", "tpch_v64_slm", "update_blockd_only", "diag_blockd", "verify", "manifest", "probe_e05"],
        default="all",
    )
    parser.add_argument("--bdceff3c-bin", default=None, help="Path to duckdb_bdceff3c_rel binary")
    parser.add_argument("--slm-bin", default=None, help="Path to slm_vanilla_rel binary")
    parser.add_argument("--include-v110", action="store_true", default=True, help="Generate bdceff3c STORAGE_VERSION v1.1.0 DB")
    parser.add_argument("--no-v110", dest="include_v110", action="store_false")
    parser.add_argument("--skip-dbgen", action="store_true", help="Reuse existing v69 DB and canonical Parquet")
    parser.add_argument("--diag-bin", default=None, help="Path to duckdb_bdceff3c_diag binary")
    parser.add_argument("--update-blockd-only", action="store_true", help="Alias for --step update_blockd_only")
    args = parser.parse_args()
    if args.update_blockd_only:
        args.step = "update_blockd_only"

    ensure_dirs()
    check_headroom()

    if args.step == "probe_e05":
        bdceff3c_bin = resolve_duckdb_binary(
            args.bdceff3c_bin,
            ["duckdb_bdceff3c_rel", "bdceff3c_rel"],
            [
                os.path.join(FULL_V1_ROOT, "builds/duckdb_bdceff3c_rel/duckdb"),
                "/root/phase0_memsnap/vldb_paper/pilot_v0/builds/duckdb_bdceff3c_rel/duckdb",
            ],
            "duckdb_bdceff3c_rel",
        )
        probe_e05(bdceff3c_bin)
        return 0

    bdceff3c_bin, slm_bin = resolve_binaries(args)
    timings: Dict[str, Any] = {}
    e05_report: Optional[Dict[str, Any]] = None
    tpch_report: Optional[Dict[str, Any]] = None
    tpch_slm_report: Optional[Dict[str, Any]] = None
    blockd_diag_sanity: Optional[Dict[str, Any]] = None

    if args.step == "diag_blockd":
        diag_bin = resolve_diag_binary(args.diag_bin)
        blockd_diag_sanity = run_blockd_diag_sanity(diag_bin, E05_DB)

    if args.step == "update_blockd_only":
        diag_bin = resolve_diag_binary(args.diag_bin)
        upd = update_e05_sparse_blockd_only(bdceff3c_bin, diag_bin)
        timings["blockd_update_sec"] = upd["blockd_update_sec"]
        e05_report = upd["e05_report"]
        blockd_diag_sanity = upd["diag_sanity"]

    if args.step in ("all", "e05"):
        timings.update(generate_e05_ctrl(bdceff3c_bin))
        e05_report = verify_e05_invariants(bdceff3c_bin, E05_DB)
        diag_bin = resolve_diag_binary(args.diag_bin)
        blockd_diag_sanity = run_blockd_diag_sanity(diag_bin, E05_DB)

    if args.step in ("all", "tpch_sf1"):
        timings.update(generate_tpch_suite(bdceff3c_bin, slm_bin, sf=1, include_v110=False, skip_dbgen=args.skip_dbgen))

    if args.step in ("all", "tpch_sf30"):
        timings.update(generate_tpch_suite(bdceff3c_bin, slm_bin, sf=30, include_v110=args.include_v110, skip_dbgen=args.skip_dbgen))
    elif args.step == "tpch_v110":
        timings["sf30_v110_load_sec"] = generate_v110_from_v69(bdceff3c_bin, TPCH_SF30_V69_DB, TPCH_SF30_V110_DB, mem_limit="64GB")

    if args.step in ("all", "tpch_v64_slm"):
        slm_timings, tpch_slm_report = generate_tpch_v64_slm(bdceff3c_bin, slm_bin)
        timings.update(slm_timings)

    if args.step == "verify":
        e05_report = verify_e05_invariants(bdceff3c_bin, E05_DB)
        tpch_report = verify_tpch_cross_version(bdceff3c_bin, slm_bin, include_v110=args.include_v110)
    elif args.step in ("all", "tpch_sf30"):
        if os.path.exists(TPCH_SF30_V69_DB) and os.path.exists(TPCH_SF1_V69_DB):
            tpch_report = verify_tpch_cross_version(bdceff3c_bin, slm_bin, include_v110=args.include_v110)

    if args.step in ("all", "tpch_v64_slm", "update_blockd_only", "diag_blockd", "manifest"):
        mf_path = os.path.join(MANIFESTS_DIR, "data_manifest.json")
        if os.path.exists(mf_path):
            with open(mf_path, "r") as f:
                prev_mf = json.load(f)
            merged_timings = dict(prev_mf.get("timings_sec") or {})
            merged_timings.update(timings)
            timings = merged_timings
        if e05_report is None and os.path.exists(os.path.join(LOGS_DIR, "data_e05_invariants.json")):
            with open(os.path.join(LOGS_DIR, "data_e05_invariants.json"), "r") as f:
                e05_report = json.load(f)
        if tpch_report is None and os.path.exists(os.path.join(LOGS_DIR, "data_storage_info.json")):
            with open(os.path.join(LOGS_DIR, "data_storage_info.json"), "r") as f:
                tpch_report = json.load(f)
        if tpch_slm_report is None and os.path.exists(os.path.join(LOGS_DIR, "data_slm_storage_info.json")):
            with open(os.path.join(LOGS_DIR, "data_slm_storage_info.json"), "r") as f:
                tpch_slm_report = json.load(f)
        if blockd_diag_sanity is None and os.path.exists(os.path.join(LOGS_DIR, "data_blockd_diag_sanity.json")):
            with open(os.path.join(LOGS_DIR, "data_blockd_diag_sanity.json"), "r") as f:
                blockd_diag_sanity = json.load(f)
        write_manifest(bdceff3c_bin, slm_bin, timings, e05_report, tpch_report, args.include_v110, tpch_slm_report, blockd_diag_sanity)

    log("Done (step=%s)." % args.step)
    return 0


if __name__ == "__main__":
    sys.exit(main())
