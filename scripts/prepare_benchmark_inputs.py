#!/usr/bin/env python3
"""Prepare the DuckDB IMDb/JOB and ClickBench inputs from the original archives.

The IMDb schemas, CSV import options, and ClickBench conversions follow
full_v1/scripts/gen_b3_data.py in the experiment workspace.
"""
import argparse
import hashlib
import os
import shutil
import subprocess
import tarfile
import tempfile
from pathlib import Path


IMDB_ARCHIVE_SHA256 = "25f9d893c54f903366e0c263f88db0d429dbc2b159d4987ebc1e203242a7e988"
CLICKBENCH_PARQUET_SHA256 = "a390f6cb782f6aaef278c72fc1dd86c4f30bc843ebab3c159e9bd4d45ddb079f"
CLICKBENCH_DDL_SHA256 = "8065807651b163ab7006b8e451d820e2f6ddc757a6c6bd033800fe1dbc3f81e7"
CLICKBENCH_ROWS = 99_997_497

# table: (expected row count, DuckDB column definitions)
IMDB_TABLES = {
    'aka_name': (901343, 'id INTEGER, person_id INTEGER, name VARCHAR, imdb_index VARCHAR, name_pcode_cf VARCHAR, name_pcode_nf VARCHAR, surname_pcode VARCHAR, md5sum VARCHAR'),
    'aka_title': (361472, 'id INTEGER, movie_id INTEGER, title VARCHAR, imdb_index VARCHAR, kind_id INTEGER, production_year INTEGER, phonetic_code VARCHAR, episode_of_id INTEGER, season_nr INTEGER, episode_nr INTEGER, note VARCHAR, md5sum VARCHAR'),
    'cast_info': (36244344, 'id INTEGER, person_id INTEGER, movie_id INTEGER, person_role_id INTEGER, note VARCHAR, nr_order INTEGER, role_id INTEGER'),
    'char_name': (3140339, 'id INTEGER, name VARCHAR, imdb_index VARCHAR, imdb_id INTEGER, name_pcode_nf VARCHAR, surname_pcode VARCHAR, md5sum VARCHAR'),
    'comp_cast_type': (4, 'id INTEGER, kind VARCHAR'),
    'company_name': (234997, 'id INTEGER, name VARCHAR, country_code VARCHAR, imdb_id INTEGER, name_pcode_nf VARCHAR, name_pcode_sf VARCHAR, md5sum VARCHAR'),
    'company_type': (4, 'id INTEGER, kind VARCHAR'),
    'complete_cast': (135086, 'id INTEGER, movie_id INTEGER, subject_id INTEGER, status_id INTEGER'),
    'info_type': (113, 'id INTEGER, info VARCHAR'),
    'keyword': (134170, 'id INTEGER, keyword VARCHAR, phonetic_code VARCHAR'),
    'kind_type': (7, 'id INTEGER, kind VARCHAR'),
    'link_type': (18, 'id INTEGER, link VARCHAR'),
    'movie_companies': (2609129, 'id INTEGER, movie_id INTEGER, company_id INTEGER, company_type_id INTEGER, note VARCHAR'),
    'movie_info': (14835720, 'id INTEGER, movie_id INTEGER, info_type_id INTEGER, info VARCHAR, note VARCHAR'),
    'movie_info_idx': (1380035, 'id INTEGER, movie_id INTEGER, info_type_id INTEGER, info VARCHAR, note VARCHAR'),
    'movie_keyword': (4523930, 'id INTEGER, movie_id INTEGER, keyword_id INTEGER'),
    'movie_link': (29997, 'id INTEGER, movie_id INTEGER, linked_movie_id INTEGER, link_type_id INTEGER'),
    'name': (4167491, 'id INTEGER, name VARCHAR, imdb_index VARCHAR, imdb_id INTEGER, gender VARCHAR, name_pcode_cf VARCHAR, name_pcode_nf VARCHAR, surname_pcode VARCHAR, md5sum VARCHAR'),
    'person_info': (2963664, 'id INTEGER, person_id INTEGER, info_type_id INTEGER, info VARCHAR, note VARCHAR'),
    'role_type': (12, 'id INTEGER, role VARCHAR'),
    'title': (2528312, 'id INTEGER, title VARCHAR, imdb_index VARCHAR, kind_id INTEGER, production_year INTEGER, imdb_id INTEGER, phonetic_code VARCHAR, episode_of_id INTEGER, season_nr INTEGER, episode_nr INTEGER, series_years VARCHAR, md5sum VARCHAR'),

}


def check_input(path: Path, expected: str) -> None:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(4 << 20), b""):
            digest.update(chunk)
    if digest.hexdigest() != expected:
        raise ValueError(f"Unexpected SHA-256 for {path}")


def sql_path(path: Path) -> str:
    return "'" + str(path).replace("'", "''") + "'"


def run(duckdb: Path, database: Path, sql: str, readonly: bool = False) -> str:
    cmd = [str(duckdb), "-batch", "-bail", "-csv", "-noheader"]
    if readonly:
        cmd.append("-readonly")
    return subprocess.run(
        cmd + [str(database)], input=sql, text=True, stdout=subprocess.PIPE, check=True,
    ).stdout


def prepare_imdb(duckdb: Path, source: Path, work: Path, database: Path) -> None:
    check_input(source, IMDB_ARCHIVE_SHA256)
    extracted = set()
    with tarfile.open(source, "r:gz") as archive:
        for member in archive:
            filename = Path(member.name).name
            table = Path(filename).stem
            if not member.isfile() or not filename.endswith(".csv") or table not in IMDB_TABLES:
                continue
            if table in extracted:
                raise ValueError(f"Duplicate {filename} in {source}")
            with archive.extractfile(member) as infile, (work / filename).open("wb") as outfile:
                shutil.copyfileobj(infile, outfile)
            extracted.add(table)
    if extracted != set(IMDB_TABLES):
        raise ValueError(f"Missing IMDb tables: {sorted(set(IMDB_TABLES) - extracted)}")

    sql = ["SET threads=1;"]
    for table, (_, ddl) in IMDB_TABLES.items():
        sql.append(f"CREATE TABLE {table} ({ddl});")
        sql.append(f"""COPY {table} FROM {sql_path(work / (table + '.csv'))}
            (FORMAT CSV, HEADER false, DELIMITER ',', QUOTE '"', ESCAPE '\\', NULL '');""")
    run(duckdb, database, "\n".join(sql + ["CHECKPOINT;"]))
    checks = "\n".join(f"SELECT '{table}', count(*) FROM {table};" for table in IMDB_TABLES)
    rows = dict(line.split(",", 1) for line in run(duckdb, database, checks, readonly=True).splitlines())
    for table, (expected, _) in IMDB_TABLES.items():
        if int(rows[table]) != expected:
            raise RuntimeError(f"Unexpected count for {table}: {rows[table]}, expected {expected}")


def prepare_clickbench(duckdb: Path, parquet: Path, schema: Path, database: Path) -> None:
    check_input(schema, CLICKBENCH_DDL_SHA256)
    check_input(parquet, CLICKBENCH_PARQUET_SHA256)
    sql = (
        "SET threads=1;\n" + schema.read_text() +
        f"""
INSERT INTO hits SELECT * REPLACE (
    make_date(EventDate) AS EventDate,
    epoch_ms(EventTime * 1000) AS EventTime,
    epoch_ms(ClientEventTime * 1000) AS ClientEventTime,
    epoch_ms(LocalEventTime * 1000) AS LocalEventTime
) FROM read_parquet({sql_path(parquet)}, binary_as_string=True);
CHECKPOINT;
"""
    )
    run(duckdb, database, sql)
    rows = int(run(duckdb, database, "SELECT count(*) FROM hits;", readonly=True).strip())
    if rows != CLICKBENCH_ROWS:
        raise RuntimeError(f"Unexpected hits row count: {rows}; expected {CLICKBENCH_ROWS}")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--duckdb", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    modes = parser.add_subparsers(dest="benchmark", required=True)
    imdb = modes.add_parser("imdb")
    imdb.add_argument("--archive", type=Path, required=True)
    clickbench = modes.add_parser("clickbench")
    clickbench.add_argument("--parquet", type=Path, required=True)
    clickbench.add_argument("--schema", type=Path, required=True)
    args = parser.parse_args()
    duckdb = args.duckdb.resolve(strict=True)
    output = args.output.absolute()
    if output.exists() or output.is_symlink():
        parser.error(f"{output} already exists")
    output.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix=".benchmark-", dir=output.parent) as temp:
        work = Path(temp)
        database = work / output.name
        if args.benchmark == "imdb":
            prepare_imdb(duckdb, args.archive.resolve(strict=True), work, database)
        else:
            prepare_clickbench(duckdb, args.parquet.resolve(strict=True), args.schema.resolve(strict=True), database)
        os.link(database, output)
    print(f"Prepared {output}")


if __name__ == "__main__":
    main()
