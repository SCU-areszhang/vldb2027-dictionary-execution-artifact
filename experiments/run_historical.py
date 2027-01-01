#!/usr/bin/env python3
"""Run historical paper experiments in fresh, relocated workspaces."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
from pathlib import Path

from historical.replay_p01 import replay


REPO = Path(__file__).resolve().parents[1]
ORIGINAL = REPO / "experiments/historical/original"
HOST_ROOT = "/root/phase0_memsnap/vldb_paper"
HOST_SHM = "/dev/shm/vldb_paper"
CLICKBENCH_PIN = "cba7e519a5d81d74d35a85736a759b0793b70831"
JOB_PIN = "a39603662e023e449cb2121997a5034df9e02ebf"


def digest(path: Path) -> str:
    sha = hashlib.sha256()
    with path.open("rb") as source:
        for chunk in iter(lambda: source.read(1024 * 1024), b""):
            sha.update(chunk)
    return sha.hexdigest()


def env_path(name: str) -> Path:
    value = os.environ.get(name)
    if not value:
        raise SystemExit(f"Set {name} before running historical experiments")
    return Path(value).resolve(strict=True)


def checkout(name: str, expected: str) -> Path:
    path = env_path(name)
    commit = subprocess.check_output(["git", "-C", str(path), "rev-parse", "HEAD"], text=True).strip()
    if commit != expected or subprocess.check_output(["git", "-C", str(path), "status", "--porcelain"]).strip():
        raise SystemExit(f"{name} must be a clean checkout at {expected}")
    return path


def link(path: Path, source: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.symlink_to(source.resolve(strict=True))


def setup(root: Path, scratch: Path) -> None:
    for path in (root, scratch):
        if not re.fullmatch(r"[/A-Za-z0-9_.-]+", str(path)):
            raise SystemExit(f"Historical drivers require an alphanumeric workspace path: {path}")
    root.mkdir(parents=True, exist_ok=False)
    scratch.mkdir(parents=True, exist_ok=False)
    for original in sorted(ORIGINAL.rglob("*")):
        if not original.is_file() or "__pycache__" in original.parts:
            continue
        dest = root / original.relative_to(ORIGINAL)
        if dest.name in ("audit.sql", "layout.sql") and dest.parent.name == "P12-data01":
            continue  # Recreated by the generator, retained in original for provenance.
        dest.parent.mkdir(parents=True, exist_ok=True)
        if original.suffix == ".py":
            source = original.read_text().replace(HOST_ROOT, str(root)).replace(HOST_SHM, str(scratch))
            dest.write_text(source)
        else:
            shutil.copyfile(original, dest)


def replace(path: Path, old: str, new: str) -> None:
    source = path.read_text()
    if source.count(old) != 1:
        raise RuntimeError(f"Unexpected archived source in {path}: {old}")
    path.write_text(source.replace(old, new))


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("group", choices=("fixed-rids", "duckdb", "clickhouse", "demand", "prefix", "job-traces"))
    parser.add_argument("--work", type=Path, required=True)
    parser.add_argument("--scratch", type=Path, required=True)
    args = parser.parse_args()
    if not __debug__:
        raise SystemExit("Run without Python optimization so that validation assertions are enabled")
    root = args.work.resolve()
    scratch = args.scratch.resolve()
    bins = env_path("VLDB_ARTIFACT_ROOT") / "v5_runs/bin"
    upstream = env_path("VLDB_DUCKDB_UPSTREAM_BIN")
    release = bins / "duckdb_historical_rel"
    profiler = bins / "duckdb_historical_prof"
    setup(root, scratch)
    home = root / "home"
    home.mkdir()
    clean_env = {
        key: value for key, value in os.environ.items()
        if not key.startswith(("P09_", "REV2_")) and key not in ("PYTHONPATH", "PYTHONOPTIMIZE")
    }
    clean_env.update(HOME=str(home), PYTHONUNBUFFERED="1", LC_ALL="C")
    independent = root / "independent_runs"
    rev2 = root / "rev2_vldb"
    full = root / "full_v1"
    published = full / "data/b3"
    link(full / "builds/duckdb_bdceff3c_rel/duckdb", upstream)
    link(rev2 / "builds/duckdb_rev2_rel/duckdb", release)
    link(rev2 / "builds/duckdb_rev2_prof/duckdb", profiler)

    def run(script: Path, *arguments: str) -> None:
        print(f"[Historical] {script.relative_to(root)} {' '.join(arguments)}", flush=True)
        subprocess.run([sys.executable, str(script), *arguments], cwd=script.parent, env=clean_env, check=True)

    def rev(script: str) -> None:
        run(rev2 / "scripts" / (script + ".py"))

    if args.group == "fixed-rids":
        control = env_path("VLDB_CONTROL_DB")
        plan, = independent.glob("P01-*/result.json")
        replay(plan, independent / "P01-replay", upstream, release, profiler, control)
        link(scratch / "full_v1/e05_ctrl.duckdb", control)
        link(scratch / "rev2_vldb/e05_clean_sweep.duckdb", env_path("VLDB_CLEAN_SWEEP_DB"))
        rev("run_p0_1_dual_ablation")
    elif args.group in ("prefix", "job-traces"):
        link(scratch / "rev2_vldb/e05_clean_sweep.duckdb", env_path("VLDB_CLEAN_SWEEP_DB"))
        build_dir = env_path("VLDB_HISTORICAL_BUILD")
        prof_build = build_dir / "historical-prof"
        link(rev2 / "src/duckdb_rev2", build_dir / "duckdb-historical")
        digest_upstream, digest_release = digest(upstream), digest(release)
        prefix_scripts = ["P02a-01/prefix_pair.py"]
        if args.group == "prefix":
            prefix_scripts.append("P02b-01/prefix_constant.py")
        for script in prefix_scripts:
            path = independent / script
            replace(path, "build=rev/'builds/duckdb_rev2_prof'", f"build=Path({str(prof_build)!r})")
            replace(path, "src=rev/'src/duckdb_rev2/src/storage/compression/dict_fsst.cpp'",
                    "src=(rev/'src/duckdb_rev2/src/storage/compression/dict_fsst.cpp').resolve()")
            replace(path, "b8a9a8f33144bd703aad4d75e60fe728c94f544ee609b816b9aa60ddbd2be879", digest_upstream)
            replace(path, "0329d716946178717bb71c5bb65ab6b7e6fd06a1a91272599cb111ccf1439bd8", digest_release)
            run(path, "gate")
            if args.group == "prefix":
                run(path, "time")

        if args.group == "job-traces":
            link(published / "join-order-benchmark", checkout("VLDB_JOB_SOURCE", JOB_PIN))
            link(scratch / "rev2_vldb/imdb_v69.duckdb", env_path("VLDB_JOB_DB"))
            link(scratch / "full_v1/e05_ctrl.duckdb", env_path("VLDB_CONTROL_DB"))
            census = independent / "P04-01/state_census.py"
            replace(census, "build=rev/'builds/duckdb_rev2_prof'", f"build=Path({str(prof_build)!r})")
            replace(census, "b8a9a8f33144bd703aad4d75e60fe728c94f544ee609b816b9aa60ddbd2be879", digest_upstream)
            run(census, "pilot")
            run(census, "expand")
            outer = independent / "P06-02/outer_select.py"
            replace(outer, "rev in Path(v).resolve().parents", f"Path({str(prof_build)!r}) in Path(v).resolve().parents")
            gold = json.loads((REPO / "data/job_inputs/upstream_digests.json").read_bytes())
            (independent / "P05-01/equality_upstream.json").write_text(json.dumps({"digests": gold}))
            run(outer)
    elif args.group == "clickhouse":
        link(full / "builds/clickhouse_26_11/usr/bin/clickhouse", env_path("VLDB_CLICKHOUSE_BIN"))
        link(scratch / "full_v1/tpch_sf30_v69.duckdb", env_path("VLDB_TPCH_DB"))
        for script in (
            "run_p0_3_clickhouse_controlled", "run_p0_3b_cleanup",
            "run_rev3_ch_w1_w4_w6", "run_rev4_ch_w1_w5", "run_rev5_ch",
        ):
            rev(script)
    else:
        clickbench = env_path("VLDB_CLICKBENCH_DB")
        link(published / "ClickBench", checkout("VLDB_CLICKBENCH_SOURCE", CLICKBENCH_PIN))
        clean_env["CLICKBENCH_DATABASE"] = str(clickbench)
        if args.group == "duckdb":
            imdb = env_path("VLDB_JOB_DB")
            tpch = env_path("VLDB_TPCH_DB")
            link(published / "join-order-benchmark", checkout("VLDB_JOB_SOURCE", JOB_PIN))
            link(scratch / "rev2_vldb/imdb_v69.duckdb", imdb)
            link(scratch / "rev2_vldb/clickbench_v69.duckdb", clickbench)
            link(scratch / "rev2_vldb/e05_clean_sweep.duckdb", env_path("VLDB_CLEAN_SWEEP_DB"))
            link(scratch / "full_v1/e05_ctrl.duckdb", env_path("VLDB_CONTROL_DB"))
            link(scratch / "full_v1/tpch_sf30_v69.duckdb", tpch)
            clean_env.update(IMDB_DATABASE=str(imdb), TPCH_DATABASE=str(tpch))
            # The byte hashes in the old gate identify the original binaries. Pin
            # this launch to the local build and keep exact query/reference checks.
            legality = independent / "P07-01/clickbench_legality.py"
            replace(legality, "0329d716946178717bb71c5bb65ab6b7e6fd06a1a91272599cb111ccf1439bd8", digest(release))
            replace(legality, "b8a9a8f33144bd703aad4d75e60fe728c94f544ee609b816b9aa60ddbd2be879", digest(upstream))
            replace(legality, "18168426496", str(clickbench.stat().st_size))
            run(legality)
            suite = independent / "P08-01/full_equivalence.py"
            link(suite.parent / "legality_summary.json", legality.parent / "summary.json")
            replace(suite, "5db5eff85b710e6d52d5b695ecfb53712c76fdbd75cb8109bcb841ad88127c1f", digest(imdb))
            replace(suite, "8581558272", str(tpch.stat().st_size))
            run(suite)
            loader = full / "scripts/run_b3_e06_e08.py"
            loader.write_text(
                "import json\nfrom pathlib import Path\n"
                "def load_job_113_queries():\n"
                f"    queries = json.loads(Path({str(REPO / 'data/job_inputs/queries.json')!r}).read_bytes())\n"
                "    names = sorted(queries, key=lambda name: (int(name[:-1]), name))\n"
                "    return [('JOB_' + name, queries[name]) for name in names]\n"
            )
            for script in (
                "run_p0_2_standard_counterfactual", "run_p0_2b_select_only",
                "run_rev4_duckdb_w2_w3_w6", "run_rev5_duckdb",
            ):
                rev(script)
        else:
            demand_rel = bins / "duckdb_v5_rel"
            demand_prof = bins / "duckdb_v5_prof"
            build = independent / "P09-build01"
            link(build / "demand_rel", demand_rel)
            link(build / "demand_prof", demand_prof)
            build.joinpath("build.json").write_text(json.dumps({
                "ok": True,
                "sha": {"rel": digest(demand_rel), "prof": digest(demand_prof), "base_rel": digest(release)},
            }))
            original_upstream = "b8a9a8f33144bd703aad4d75e60fe728c94f544ee609b816b9aa60ddbd2be879"
            actual_upstream = digest(upstream)
            generate = independent / "P12-data01/scale.py"
            p12 = independent / "P12-01/bench.py"
            p13 = independent / "P13-01/standard.py"
            for script in (generate, p12, p13):
                replace(script, original_upstream, actual_upstream)
            replace(p13, "98d610992ac4d0856023db81939c5f3bd4f8de75c01a2f97af0cc31b500e68b7", digest(clickbench))
            run(generate)
            clean_env["INPUT_DB"] = str(generate.parent / "matched.duckdb")
            for script in (p12, p13):
                for phase in ("gate", "time"):
                    run(script, phase)
            run(p13.parent / "extract.py")


if __name__ == "__main__":
    main()
