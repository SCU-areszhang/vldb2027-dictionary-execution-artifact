#!/usr/bin/env python3
"""Generate the single-threaded TPC-H SF30 v69 input for the historical experiments."""

import argparse
import json
import os
import subprocess
import tempfile
from pathlib import Path


EXPECTED_ROWS = {
    "customer": 4_500_000,
    "lineitem": 179_998_372,
    "nation": 25,
    "orders": 45_000_000,
    "part": 6_000_000,
    "partsupp": 24_000_000,
    "region": 5,
    "supplier": 300_000,
}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--duckdb", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    output = args.output.absolute()
    output.parent.mkdir(parents=True, exist_ok=True)
    binary = str(args.duckdb.resolve(strict=True))
    verify = " UNION ALL ".join(
        f"SELECT '{table}' AS name, count(*) AS n FROM {table}"
        for table in EXPECTED_ROWS
    )
    with tempfile.TemporaryDirectory(prefix=".tpch-input-", dir=output.parent) as work:
        database = Path(work) / output.name
        if output.exists():
            database = output
        else:
            subprocess.run(
                [binary, "-batch", "-bail", str(database)],
                input="SET threads=1; SET memory_limit='64GB'; CALL dbgen(sf=30); CHECKPOINT;",
                text=True,
                check=True,
            )
        result = subprocess.check_output(
            [binary, "-batch", "-bail", "-readonly", "-json", str(database), "-c", verify],
            text=True,
        )
        rows = {row["name"]: row["n"] for row in json.loads(result)}
        if rows != EXPECTED_ROWS:
            raise SystemExit(f"Unexpected TPC-H SF30 table counts: {rows}")
        if database != output:
            os.link(database, output)
    print(f"Verified TPC-H SF30 database {output}")


if __name__ == "__main__":
    main()
