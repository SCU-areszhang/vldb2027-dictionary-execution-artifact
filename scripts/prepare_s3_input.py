#!/usr/bin/env python3
"""Restore the original e05 clean-sweep database used by S3."""

import argparse
import gzip
import hashlib
import os
import shutil
import tempfile
import urllib.request
from pathlib import Path


ASSET = (
    "https://github.com/SCU-areszhang/vldb2027-dictionary-execution-artifact"
    "/releases/download/w1-inputs-v1/e05_clean_sweep.duckdb.gz"
)
ARCHIVE_SHA256 = "a6a4707e06507ac4f97a4b290ed61cdb4acaf9f0adb9cfc850e9d93aa67d90cb"
DATABASE_SHA256 = "187484bf4fe500ca4163d74072c71b81ccd01d072640210897e68d42ac81ed77"


def verify(path: Path, expected: str) -> None:
    digest = hashlib.sha256()
    with path.open("rb") as source:
        for chunk in iter(lambda: source.read(1024 * 1024), b""):
            digest.update(chunk)
    if digest.hexdigest() != expected:
        raise SystemExit(f"SHA-256 mismatch for {path}: {digest.hexdigest()}")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--archive", type=Path, help="Use a local copy of the release asset")
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    output = args.output.absolute()
    output.parent.mkdir(parents=True, exist_ok=True)
    if output.exists():
        verify(output, DATABASE_SHA256)
        print(f"Verified {output}")
        return

    with tempfile.TemporaryDirectory(prefix=".s3-input-", dir=output.parent) as work:
        workspace = Path(work)
        archive = args.archive
        if archive is None:
            archive = workspace / "e05_clean_sweep.duckdb.gz"
            with urllib.request.urlopen(ASSET, timeout=120) as src, archive.open("wb") as dst:
                shutil.copyfileobj(src, dst)
        verify(archive, ARCHIVE_SHA256)
        database = workspace / "e05_clean_sweep.duckdb"
        with gzip.open(archive, "rb") as src, database.open("wb") as dst:
            shutil.copyfileobj(src, dst)
        verify(database, DATABASE_SHA256)
        # Atomic, and fails if another process already created the destination.
        os.link(database, output)
    print(f"Prepared and verified {output}")


if __name__ == "__main__":
    main()
