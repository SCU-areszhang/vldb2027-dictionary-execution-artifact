"""Replay the archived one-core, fixed-row-ID experiment using fresh binaries."""

import json
import os
import re
import subprocess
from pathlib import Path


TIMER = re.compile(r"Run Time \(s\):\s+real\s+(\d+\.\d+)\s+user\s+(\d+\.\d+)\s+sys\s+(\d+\.\d+)\n")


def replay(plan: Path, results: Path, upstream: Path, release: Path, profiler: Path, database: Path) -> None:
    runs = json.loads(plan.read_bytes())["runs"]
    binaries = dict(duckdb_bdceff3c_rel=upstream, duckdb_rev2_rel=release, duckdb_rev2_prof=profiler)
    outputs = []
    results.mkdir(parents=True, exist_ok=False)
    for run in runs:
        tag = run["tag"]
        arm = Path(run["cmd"][3]).parent.name
        env = {key: value for key, value in os.environ.items() if not key.startswith(("REV2_", "P09_"))}
        env.update(run["env"], HOME=str(results), TMPDIR=str(results), OMP_NUM_THREADS="1")
        profile = results / f"{tag}.json"
        if "REV2_PROF_OUT" in env:
            env["REV2_PROF_OUT"] = str(profile)
        cmd = ["taskset", "-c", "0", str(binaries[arm]), "-readonly", str(database), *run["cmd"][6:]]
        process = subprocess.run(cmd, cwd=results, input=run["sql"], text=True, capture_output=True, env=env, check=True)
        (results / f"{tag}.stdout").write_text(process.stdout)
        (results / f"{tag}.stderr").write_text(process.stderr)
        assert not process.stderr and TIMER.sub("", process.stdout) == TIMER.sub("", run["stdout"]), tag
        row = {"tag": tag}
        if profile.exists():
            counters = json.loads(profile.read_bytes())
            assert counters["segments_built"] == run["prof"]["segments_built"], tag
            row["segments_built"] = counters["segments_built"]
        if "times_ms" in run:
            order = re.findall(r"(?m)^\.print (\S+)$", run["sql"])
            samples = TIMER.findall(process.stdout)
            assert len(samples) == len(order), tag
            row["times_ms"] = {
                layout: {"wall": float(wall) * 1000, "cpu": (float(user) + float(system)) * 1000}
                for layout, (wall, user, system) in zip(order, samples)
            }
        outputs.append(row)
        print(f"[P01] {tag}", flush=True)
    (results / "result.json").write_text(json.dumps({"complete": True, "runs": outputs}, indent=2))
