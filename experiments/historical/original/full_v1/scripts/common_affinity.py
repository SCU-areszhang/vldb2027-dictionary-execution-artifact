#!/usr/bin/env python3
"""Common CPU/NUMA affinity discovery, idleness checks, process runner,
fail-closed active-execution /proc/<pid> & numastat capture, diagnostic JSON parsing,
and launch-block statistical inference for E00-Full v1.
Python 3.8+ compatible, standard library only.
"""

import csv
import dataclasses
from datetime import datetime, timezone
import glob
import hashlib
import itertools
import json
import math
import os
import shutil
import re
import shlex
import statistics
import subprocess
import threading
import time
from typing import Any, Dict, List, Optional, Sequence, Set, Tuple

FULL_V1_ROOT = "/root/phase0_memsnap/vldb_paper/full_v1"
SHM_ROOT = "/dev/shm/vldb_paper/full_v1"

DEFAULT_BUILDS = {
    "duckdb_v201_rel": os.path.join(FULL_V1_ROOT, "builds/duckdb_v201_rel/duckdb"),
    "duckdb_bdceff3c_rel": os.path.join(FULL_V1_ROOT, "builds/duckdb_bdceff3c_rel/duckdb"),
    "duckdb_bdceff3c_diag": os.path.join(FULL_V1_ROOT, "builds/duckdb_bdceff3c_diag/duckdb"),
    "duckdb_bdceff3c_reorg": os.path.join(FULL_V1_ROOT, "builds/duckdb_bdceff3c_reorg/duckdb"),
    "slm_repaired_rel": os.path.join(FULL_V1_ROOT, "builds/slm_repaired_rel/duckdb"),
    "clickhouse_26_11": os.path.join(FULL_V1_ROOT, "builds/clickhouse_26_11/clickhouse"),
}

COMPETING_PROC_RE = re.compile(
    r"(?:^|/|\s)(?:duckdb|clickhouse(?:-server|-client)?|cmake|ninja|clang(?:\+\+)?|g\+\+|gcc|cc1plus|lld?|gen_b1_data|run_e01|run_batch1|verify_)(?:\s|$)",
    re.IGNORECASE,
)

# Exact two-sided 95% Student-t critical values (quantile 0.975) by df
T_CRIT_95_BY_DF: Dict[int, float] = {
    1: 12.706204736432095,
    2: 4.302652729911275,
    3: 3.182446305284263,
    4: 2.7764451051977987,
    5: 2.5705818366147395,
    6: 2.4469118487916806,
    7: 2.3646242510102993,
    8: 2.3060041350333704,
    9: 2.2621571627409915,
    10: 2.2281388519649385,
    14: 2.1447866879169273,
    19: 2.093024054408263,
    24: 2.0638985616280205,
    29: 2.045229642132703,
}


@dataclasses.dataclass
class CpuTopology:
    physical_cores_by_node: Dict[int, List[int]]
    all_cpus_by_node: Dict[int, List[int]]
    l3_0_physical_cpus: List[int]
    cpu_to_info: Dict[int, Dict[str, int]]
    numa_nodes: List[int]
    node_mem_mb: Dict[int, int]
    distances: Dict[int, Dict[int, int]]
    raw_lscpu: str
    raw_numactl_hw: str


def format_cpu_list(cpus: Sequence[int]) -> str:
    if not cpus:
        return ""
    sorted_cpus = sorted(set(int(c) for c in cpus))
    ranges: List[str] = []
    start = prev = sorted_cpus[0]
    for c in sorted_cpus[1:]:
        if c == prev + 1:
            prev = c
        else:
            ranges.append(f"{start}-{prev}" if start != prev else str(start))
            start = prev = c
    ranges.append(f"{start}-{prev}" if start != prev else str(start))
    return ",".join(ranges)


def parse_cpu_list(spec: str) -> List[int]:
    out: List[int] = []
    for part in spec.strip().split(","):
        part = part.strip()
        if not part:
            continue
        if "-" in part:
            a, b = part.split("-", 1)
            out.extend(range(int(a), int(b) + 1))
        else:
            out.append(int(part))
    return out


def discover_topology() -> CpuTopology:
    lscpu_out = subprocess.check_output(
        ["lscpu", "-e=CPU,CORE,SOCKET,NODE,ONLINE"],
        text=True,
    )
    numactl_out = subprocess.check_output(
        ["numactl", "--hardware"],
        text=True,
    )
    if not lscpu_out.strip() or not numactl_out.strip():
        raise RuntimeError("lscpu or numactl --hardware returned empty output")

    seen_phys: Set[Tuple[int, int, int]] = set()
    physical_cores_by_node: Dict[int, List[int]] = {}
    all_cpus_by_node: Dict[int, List[int]] = {}
    cpu_to_info: Dict[int, Dict[str, int]] = {}

    lines = [ln.strip() for ln in lscpu_out.splitlines() if ln.strip()]
    header = lines[0].split()
    col_idx = {name: i for i, name in enumerate(header)}
    for req in ("CPU", "CORE", "SOCKET", "NODE", "ONLINE"):
        if req not in col_idx:
            raise RuntimeError(f"Missing column {req} in lscpu output: {header}")

    for ln in lines[1:]:
        parts = ln.split()
        if len(parts) < len(header):
            continue
        online = parts[col_idx["ONLINE"]].lower()
        if online not in ("yes", "1", "y", "true"):
            continue
        cpu = int(parts[col_idx["CPU"]])
        core = int(parts[col_idx["CORE"]])
        socket = int(parts[col_idx["SOCKET"]])
        node = int(parts[col_idx["NODE"]])
        cpu_to_info[cpu] = {"core": core, "socket": socket, "node": node}
        all_cpus_by_node.setdefault(node, []).append(cpu)
        phys_key = (node, socket, core)
        if phys_key not in seen_phys:
            seen_phys.add(phys_key)
            physical_cores_by_node.setdefault(node, []).append(cpu)

    for node in physical_cores_by_node:
        physical_cores_by_node[node].sort()
    for node in all_cpus_by_node:
        all_cpus_by_node[node].sort()

    l3_0_physical_cpus: List[int] = []
    n0_phys = physical_cores_by_node.get(0, [])
    if n0_phys:
        l3_path = f"/sys/devices/system/cpu/cpu{n0_phys[0]}/cache/index3/shared_cpu_list"
        if os.path.exists(l3_path):
            with open(l3_path, "r") as f:
                shared = set(parse_cpu_list(f.read()))
            l3_0_physical_cpus = [c for c in n0_phys if c in shared]
        if not l3_0_physical_cpus:
            l3_0_physical_cpus = n0_phys[:8]

    numa_nodes: List[int] = []
    node_mem_mb: Dict[int, int] = {}
    distances: Dict[int, Dict[int, int]] = {}
    in_dist = False
    dist_cols: List[int] = []

    for ln in numactl_out.splitlines():
        s = ln.strip()
        m_avail = re.match(r"^available:\s+\d+\s+nodes\s+\(([^)]+)\)", s)
        if m_avail:
            numa_nodes = parse_cpu_list(m_avail.group(1))
            continue
        m_size = re.match(r"^node\s+(\d+)\s+size:\s+(\d+)\s+MB", s)
        if m_size:
            node_mem_mb[int(m_size.group(1))] = int(m_size.group(2))
            continue
        if s.startswith("node distances:"):
            in_dist = True
            continue
        if in_dist:
            if s.startswith("node "):
                dist_cols = [int(x) for x in s.split()[1:]]
            elif re.match(r"^\d+:", s):
                row_node_str, rest = s.split(":", 1)
                row_node = int(row_node_str.strip())
                vals = [int(x) for x in rest.split()]
                distances[row_node] = {
                    dist_cols[i]: vals[i] for i in range(min(len(dist_cols), len(vals)))
                }

    if not numa_nodes:
        numa_nodes = sorted(physical_cores_by_node.keys())

    return CpuTopology(
        physical_cores_by_node=physical_cores_by_node,
        all_cpus_by_node=all_cpus_by_node,
        l3_0_physical_cpus=l3_0_physical_cpus,
        cpu_to_info=cpu_to_info,
        numa_nodes=numa_nodes,
        node_mem_mb=node_mem_mb,
        distances=distances,
        raw_lscpu=lscpu_out,
        raw_numactl_hw=numactl_out,
    )


def build_numactl_cmd(
    mode: str,
    topo: Optional[CpuTopology] = None,
    threads: Optional[int] = None,
    use_cpunodebind_only: bool = False,
) -> Tuple[List[str], Dict[str, Any]]:
    """Build verified numactl prefix for `64c_1sock`, `64c_2sock`, `8c_l3_0`, or `1c_1sock`."""
    if topo is None:
        topo = discover_topology()

    if mode == "64c_1sock":
        n_threads = threads if threads is not None else 64
        node0_phys = topo.physical_cores_by_node.get(0, [])
        if len(node0_phys) < n_threads:
            raise RuntimeError(f"Node 0 has only {len(node0_phys)} physical cores, need {n_threads}")
        chosen = node0_phys[:n_threads]
        cpu_spec = format_cpu_list(chosen)
        if use_cpunodebind_only:
            prefix = ["numactl", "--cpunodebind=0", "--membind=0"]
        else:
            prefix = ["numactl", f"--physcpubind={cpu_spec}", "--membind=0"]
        return prefix, {
            "mode": mode,
            "threads": n_threads,
            "cpus": chosen,
            "cpu_spec": cpu_spec,
            "membind": "0",
            "interleave": None,
            "numactl_prefix": prefix,
        }

    if mode == "8c_l3_0":
        n_threads = threads if threads is not None else 8
        l3_cpus = topo.l3_0_physical_cpus
        if len(l3_cpus) < n_threads:
            raise RuntimeError(f"L3 domain 0 has only {len(l3_cpus)} physical cores, need {n_threads}")
        chosen = l3_cpus[:n_threads]
        cpu_spec = format_cpu_list(chosen)
        prefix = ["numactl", f"--physcpubind={cpu_spec}", "--membind=0"]
        return prefix, {
            "mode": mode,
            "threads": n_threads,
            "cpus": chosen,
            "cpu_spec": cpu_spec,
            "membind": "0",
            "interleave": None,
            "numactl_prefix": prefix,
        }

    if mode == "64c_2sock":
        n_threads = threads if threads is not None else 64
        if n_threads % 2 != 0:
            raise ValueError(f"64c_2sock requires even thread count, got {n_threads}")
        half = n_threads // 2
        n0_phys = topo.physical_cores_by_node.get(0, [])
        n1_phys = topo.physical_cores_by_node.get(1, [])
        if len(n0_phys) < half or len(n1_phys) < half:
            raise RuntimeError(
                f"Insufficient physical cores for 2-socket split: node0={len(n0_phys)}, node1={len(n1_phys)}, need {half} each"
            )
        chosen = n0_phys[:half] + n1_phys[:half]
        cpu_spec = format_cpu_list(chosen)
        prefix = ["numactl", f"--physcpubind={cpu_spec}", "--interleave=0,1"]
        return prefix, {
            "mode": mode,
            "threads": n_threads,
            "cpus": chosen,
            "cpu_spec": cpu_spec,
            "membind": None,
            "interleave": "0,1",
            "numactl_prefix": prefix,
        }

    if mode == "1c_1sock":
        node0_phys = topo.physical_cores_by_node.get(0, [])
        if not node0_phys:
            raise RuntimeError("No physical cores on Node 0")
        chosen = [node0_phys[0]]
        cpu_spec = format_cpu_list(chosen)
        prefix = ["numactl", f"--physcpubind={cpu_spec}", "--membind=0"]
        return prefix, {
            "mode": mode,
            "threads": 1,
            "cpus": chosen,
            "cpu_spec": cpu_spec,
            "membind": "0",
            "interleave": None,
            "numactl_prefix": prefix,
        }

    raise ValueError(f"Unsupported affinity mode: {mode}")


def _get_ancestor_pids() -> Set[int]:
    pids: Set[int] = set()
    cur = os.getpid()
    while cur > 1 and cur not in pids:
        pids.add(cur)
        try:
            with open(f"/proc/{cur}/stat", "r") as f:
                data = f.read()
            rparen = data.rfind(")")
            fields = data[rparen + 2 :].split()
            cur = int(fields[1])
        except Exception:
            break
    return pids


def _measure_instant_cpu_busy_pct(interval_s: float = 0.25) -> float:
    def _read_cpu() -> Tuple[int, int]:
        with open("/proc/stat", "r") as f:
            line = f.readline().strip()
        vals = [int(x) for x in line.split()[1:]]
        idle = vals[3] + (vals[4] if len(vals) > 4 else 0)
        total = sum(vals)
        return idle, total

    i0, t0 = _read_cpu()
    time.sleep(interval_s)
    i1, t1 = _read_cpu()
    dt = max(1, t1 - t0)
    di = max(0, i1 - i0)
    return round(100.0 * (1.0 - (di / dt)), 2)


def check_server_idleness(
    max_cpu_busy_pct: float = 5.0,
    max_competing_pcpu: float = 50.0,
    allowed_pids: Optional[Set[int]] = None,
    allow_busy: bool = False,
    _retries_left: int = 15,
) -> Dict[str, Any]:
    with open("/proc/loadavg", "r") as f:
        load_parts = f.read().strip().split()
    load_1m = float(load_parts[0])
    load_5m = float(load_parts[1])
    load_15m = float(load_parts[2])
    cpu_busy_pct = _measure_instant_cpu_busy_pct(0.25)

    ps_out = subprocess.check_output(
        ["ps", "-eo", "pid=,ppid=,pcpu=,pmem=,comm=,args="],
        text=True,
    )
    ancestors = _get_ancestor_pids()
    allowed = set(allowed_pids or set()) | ancestors

    parsed_procs = []
    children_map: Dict[int, List[int]] = {}
    for ln in ps_out.splitlines():
        s = ln.strip()
        if not s:
            continue
        parts = s.split(None, 5)
        if len(parts) < 5:
            continue
        pid = int(parts[0])
        ppid = int(parts[1])
        children_map.setdefault(ppid, []).append(pid)
        parsed_procs.append((pid, ppid, parts))

    queue = list(allowed_pids or set())
    while queue:
        cur_p = queue.pop()
        for ch_p in children_map.get(cur_p, []):
            if ch_p not in allowed:
                allowed.add(ch_p)
                queue.append(ch_p)

    competing: List[Dict[str, Any]] = []
    high_cpu: List[Dict[str, Any]] = []

    for pid, ppid, parts in parsed_procs:
        if pid in allowed:
            continue
        pcpu = float(parts[2])
        pmem = float(parts[3])
        comm = parts[4]
        args = parts[5] if len(parts) > 5 else comm
        if COMPETING_PROC_RE.search(args) or COMPETING_PROC_RE.search(comm):
            competing.append({"pid": pid, "pcpu": pcpu, "pmem": pmem, "comm": comm, "args": args[:200]})
        elif pcpu > max_competing_pcpu:
            high_cpu.append({"pid": pid, "pcpu": pcpu, "pmem": pmem, "comm": comm, "args": args[:200]})

    status = {
        "load_1m": load_1m,
        "load_5m": load_5m,
        "load_15m": load_15m,
        "cpu_busy_pct": cpu_busy_pct,
        "competing_processes": competing,
        "high_cpu_processes": high_cpu,
        "idle_ok": (cpu_busy_pct <= max_cpu_busy_pct and not competing and not high_cpu),
    }

    if _retries_left > 0 and not status["idle_ok"] and not allow_busy and not competing and cpu_busy_pct <= max_cpu_busy_pct and high_cpu:
        time.sleep(2.0)
        return check_server_idleness(
            max_cpu_busy_pct=max_cpu_busy_pct,
            max_competing_pcpu=max_competing_pcpu,
            allowed_pids=allowed_pids,
            allow_busy=allow_busy,
            _retries_left=_retries_left - 1,
        )

    if not status["idle_ok"] and not allow_busy:
        raise RuntimeError(
            f"Server idleness check failed: cpu_busy_pct={cpu_busy_pct}%, load_1m={load_1m}, competing={competing}, high_cpu={high_cpu}"
        )
    return status


def read_proc_status(pid: int) -> Dict[str, Any]:
    out: Dict[str, Any] = {}
    try:
        with open(f"/proc/{pid}/status", "r") as f:
            for ln in f:
                if ":" not in ln:
                    continue
                k, v = ln.split(":", 1)
                k = k.strip()
                v = v.strip()
                if k in ("VmHWM", "VmRSS", "VmSize", "VmPeak"):
                    m = re.match(r"^(\d+)\s+kB$", v)
                    if m:
                        out[f"{k}_kb"] = int(m.group(1))
                elif k in ("Threads", "Cpus_allowed", "Cpus_allowed_list", "Mems_allowed", "Mems_allowed_list"):
                    out[k] = v
    except (FileNotFoundError, ProcessLookupError):
        pass
    return out


def utc_now_iso_us() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def sha256_file_opt(path: Optional[str]) -> Optional[str]:
    if not path or not os.path.exists(path):
        return None
    h = hashlib.sha256()
    with open(path, "rb") as f:
        while True:
            chunk = f.read(1024 * 1024)
            if not chunk:
                break
            h.update(chunk)
    return h.hexdigest()


def read_proc_cmdline(pid: int) -> str:
    try:
        with open(f"/proc/{pid}/cmdline", "rb") as f:
            raw = f.read()
        return raw.replace(b"\x00", b" ").decode("utf-8", errors="replace").strip()
    except Exception:
        return ""


def read_task_statuses(pid: int) -> List[Dict[str, Any]]:
    """Enumerate /proc/<pid>/task/*/status for all live worker threads."""
    tasks: List[Dict[str, Any]] = []
    for path in sorted(glob.glob(f"/proc/{pid}/task/*/status")):
        try:
            tid = int(path.split("/")[-2])
            info: Dict[str, Any] = {"tid": tid}
            with open(path, "r") as f:
                for ln in f:
                    if ":" not in ln:
                        continue
                    k, v = ln.split(":", 1)
                    k = k.strip()
                    v = v.strip()
                    if k in ("Name", "State", "Cpus_allowed", "Cpus_allowed_list", "Mems_allowed", "Mems_allowed_list"):
                        info[k] = v
            tasks.append(info)
        except (FileNotFoundError, ProcessLookupError, ValueError):
            continue
    tasks.sort(key=lambda x: x["tid"])
    return tasks


def parse_numa_maps(pid: int) -> Dict[str, Any]:
    node_pages: Dict[int, int] = {}
    anon_node_pages: Dict[int, int] = {}
    anon_node_kb: Dict[int, int] = {}
    file_node_pages: Dict[int, int] = {}
    file_node_kb: Dict[int, int] = {}
    raw_lines: List[str] = []
    try:
        with open(f"/proc/{pid}/numa_maps", "r") as f:
            for ln in f:
                raw_lines.append(ln.rstrip("\n"))
                is_anon = (" anon=" in ln)
                m_ps = re.search(r"\bkernelpagesize_kB=(\d+)\b", ln)
                page_kb = int(m_ps.group(1)) if m_ps else 4
                for m in re.finditer(r"\bN(\d+)=(\d+)\b", ln):
                    node = int(m.group(1))
                    pages = int(m.group(2))
                    kb = pages * page_kb
                    node_pages[node] = node_pages.get(node, 0) + pages
                    if is_anon:
                        anon_node_pages[node] = anon_node_pages.get(node, 0) + pages
                        anon_node_kb[node] = anon_node_kb.get(node, 0) + kb
                    else:
                        file_node_pages[node] = file_node_pages.get(node, 0) + pages
                        file_node_kb[node] = file_node_kb.get(node, 0) + kb
    except (FileNotFoundError, ProcessLookupError, PermissionError):
        return {
            "captured": False,
            "node_pages": {},
            "anon_node_pages": {},
            "anon_node_kb": {},
            "file_node_pages": {},
            "file_node_kb": {},
            "raw_lines": [],
        }
    return {
        "captured": len(raw_lines) > 0,
        "node_pages": node_pages,
        "anon_node_pages": anon_node_pages,
        "anon_node_kb": anon_node_kb,
        "file_node_pages": file_node_pages,
        "file_node_kb": file_node_kb,
        "line_count": len(raw_lines),
        "raw_text": "\n".join(raw_lines),
    }


def capture_numastat(pid: int) -> Dict[str, Any]:
    try:
        p = subprocess.run(
            ["numastat", "-p", str(pid)],
            capture_output=True,
            text=True,
            timeout=5,
        )
        if p.returncode != 0 or not p.stdout.strip():
            return {"captured": False, "raw_text": p.stderr.strip(), "totals_mb": {}}
        totals_mb: Dict[str, float] = {}
        nodes: List[int] = []
        for ln in p.stdout.splitlines():
            s = ln.strip()
            if s.startswith("Node ") and "Total" in s:
                nodes = [int(m.group(1)) for m in re.finditer(r"Node\s+(\d+)", s)]
            elif s.startswith("Total "):
                nums = [float(x) for x in s.split()[1:]]
                for i, nd in enumerate(nodes):
                    if i < len(nums):
                        totals_mb[f"node_{nd}_mb"] = nums[i]
                if len(nums) > len(nodes):
                    totals_mb["total_mb"] = nums[len(nodes)]
        return {"captured": bool(totals_mb), "raw_text": p.stdout, "totals_mb": totals_mb}
    except Exception as exc:
        return {"captured": False, "raw_text": str(exc), "totals_mb": {}}


def verify_numa_placement(
    affinity_meta: Dict[str, Any],
    proc_status: Dict[str, Any],
    numa_maps: Dict[str, Any],
    numastat_info: Dict[str, Any],
    task_statuses: Optional[List[Dict[str, Any]]] = None,
) -> Dict[str, Any]:
    """Fail-closed CPU/NUMA placement verification."""
    issues: List[str] = []

    if not proc_status or "Cpus_allowed_list" not in proc_status or "VmHWM_kb" not in proc_status:
        issues.append("Missing or incomplete /proc/<pid>/status capture")
    if not numa_maps.get("captured") or sum(numa_maps.get("node_pages", {}).values()) == 0:
        issues.append("Missing or empty /proc/<pid>/numa_maps capture")
    if not numastat_info.get("captured") or not numastat_info.get("totals_mb"):
        issues.append("Missing or empty numastat -p capture")
    elif float(numastat_info["totals_mb"].get("total_mb", 0.0)) <= 0.0:
        issues.append(f"numastat -p reported zero total_mb: {numastat_info['totals_mb']}")

    expected_cpu_spec = affinity_meta.get("cpu_spec")
    observed_cpus = proc_status.get("Cpus_allowed_list")
    if observed_cpus and expected_cpu_spec:
        if parse_cpu_list(observed_cpus) != parse_cpu_list(expected_cpu_spec):
            issues.append(f"CPU affinity mismatch: expected {expected_cpu_spec}, got {observed_cpus}")
    elif expected_cpu_spec:
        issues.append("Observed Cpus_allowed_list missing")

    task_count = None
    unique_task_cpus: List[str] = []
    task_outside_pin = 0
    if task_statuses is not None:
        task_count = len(task_statuses)
        if task_count == 0:
            issues.append("Missing or empty /proc/<pid>/task/*/status capture")
        elif expected_cpu_spec:
            allowed_set = set(parse_cpu_list(expected_cpu_spec))
            seen_masks = set()
            for ts in task_statuses:
                t_mask = ts.get("Cpus_allowed_list")
                if not t_mask:
                    task_outside_pin += 1
                    continue
                seen_masks.add(t_mask)
                if not set(parse_cpu_list(t_mask)).issubset(allowed_set):
                    task_outside_pin += 1
            unique_task_cpus = sorted(seen_masks)
            if task_outside_pin > 0:
                issues.append(
                    f"{task_outside_pin}/{task_count} worker threads have Cpus_allowed_list outside {expected_cpu_spec}: {unique_task_cpus}"
                )

    anon_kb = numa_maps.get("anon_node_kb", {})
    anon_pages = numa_maps.get("anon_node_pages", {})
    total_anon_kb = sum(anon_kb.values())
    mode = affinity_meta.get("mode")

    anon_remote_mb: Optional[float] = None
    anon_remote_frac: Optional[float] = None
    anon_node0_frac: Optional[float] = None

    if total_anon_kb == 0:
        issues.append("Zero anonymous pages observed in numa_maps")
    else:
        a0_kb = anon_kb.get(0, 0)
        a1_kb = anon_kb.get(1, 0)
        anon_node0_frac = a0_kb / total_anon_kb
        anon_remote_mb = a1_kb / 1024.0
        anon_remote_frac = a1_kb / total_anon_kb

        if mode in ("64c_1sock", "8c_l3_0", "1c_1sock"):
            if not (anon_remote_mb < 1.0 and anon_remote_frac < 0.01):
                issues.append(
                    f"1-sock remote anon violation in {mode}: anon_n1={anon_remote_mb:.3f}MB (frac={anon_remote_frac:.4f}, total_anon={total_anon_kb/1024.0:.2f}MB)"
                )
        elif mode == "64c_2sock":
            if not (0.35 <= anon_node0_frac <= 0.65):
                issues.append(
                    f"2-sock interleave balance violation in {mode}: anon_node0_frac={anon_node0_frac:.4f} (expected [0.35, 0.65], n0={a0_kb/1024.0:.2f}MB, n1={a1_kb/1024.0:.2f}MB)"
                )

    return {
        "ok": len(issues) == 0,
        "issues": issues,
        "expected_cpu_spec": expected_cpu_spec,
        "observed_cpus": observed_cpus,
        "node_pages": numa_maps.get("node_pages", {}),
        "anon_node_pages": anon_pages,
        "anon_node_kb": anon_kb,
        "file_node_pages": numa_maps.get("file_node_pages", {}),
        "anon_remote_mb": round(anon_remote_mb, 4) if anon_remote_mb is not None else None,
        "anon_remote_frac": round(anon_remote_frac, 6) if anon_remote_frac is not None else None,
        "anon_node0_frac": round(anon_node0_frac, 4) if anon_node0_frac is not None else None,
        "numastat_totals_mb": numastat_info.get("totals_mb", {}),
        "task_count": task_count,
        "unique_task_cpus_allowed": unique_task_cpus,
        "task_outside_pin_count": task_outside_pin,
    }


def _wait4_exitcode(status: int) -> int:
    if os.WIFEXITED(status):
        return os.WEXITSTATUS(status)
    if os.WIFSIGNALED(status):
        return -os.WTERMSIG(status)
    return 1


def run_pinned_process(
    cmd: Sequence[str],
    affinity_mode: str = "64c_1sock",
    threads: Optional[int] = None,
    topo: Optional[CpuTopology] = None,
    env: Optional[Dict[str, str]] = None,
    stdin_text: Optional[str] = None,
    cwd: Optional[str] = None,
    sample_interval_s: float = 0.01,
    log_prefix: Optional[str] = None,
    check_idle: bool = True,
    allow_busy: bool = False,
    allowed_pids: Optional[Set[int]] = None,
    timeout_s: Optional[float] = None,
    use_cpunodebind_only: bool = False,
    require_placement: bool = True,
) -> Dict[str, Any]:
    if topo is None:
        topo = discover_topology()

    idle_info = None
    if check_idle:
        idle_info = check_server_idleness(allow_busy=allow_busy, allowed_pids=allowed_pids)

    numactl_prefix, affinity_meta = build_numactl_cmd(
        affinity_mode,
        topo=topo,
        threads=threads,
        use_cpunodebind_only=use_cpunodebind_only,
    )
    full_cmd = numactl_prefix + list(cmd)
    proc_env = os.environ.copy()
    if env:
        proc_env.update(env)

    t0 = time.monotonic()
    proc = subprocess.Popen(
        full_cmd,
        stdin=subprocess.PIPE if stdin_text is not None else subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        env=proc_env,
        cwd=cwd,
    )

    stdout_chunks: List[bytes] = []
    stderr_chunks: List[bytes] = []

    def _drain(stream: Any, bucket: List[bytes]) -> None:
        try:
            while True:
                data = stream.read(65536)
                if not data:
                    break
                bucket.append(data)
        finally:
            try:
                stream.close()
            except Exception:
                pass

    def _feed_stdin() -> None:
        assert proc.stdin is not None
        try:
            if stdin_text:
                proc.stdin.write(stdin_text.encode("utf-8"))
            proc.stdin.close()
        except BrokenPipeError:
            pass

    t_out = threading.Thread(target=_drain, args=(proc.stdout, stdout_chunks), daemon=True)
    t_err = threading.Thread(target=_drain, args=(proc.stderr, stderr_chunks), daemon=True)
    t_out.start()
    t_err.start()

    if stdin_text is not None:
        t_in = threading.Thread(target=_feed_stdin, daemon=True)
        t_in.start()
    else:
        t_in = None

    stop_event = threading.Event()
    best_status: Dict[str, Any] = {}
    best_numa_maps: Dict[str, Any] = {"captured": False, "node_pages": {}}
    best_numastat: Dict[str, Any] = {"captured": False, "totals_mb": {}}
    peak_seen_rss = -1

    def _sampler() -> None:
        nonlocal best_status, best_numa_maps, best_numastat, peak_seen_rss
        iter_idx = 0
        while not stop_event.is_set():
            st = read_proc_status(proc.pid)
            if not st:
                break
            cur_metric = st.get("VmHWM_kb", st.get("VmRSS_kb", 0))
            if cur_metric >= peak_seen_rss or not best_status:
                peak_seen_rss = cur_metric
                best_status = st
                nm = parse_numa_maps(proc.pid)
                if nm.get("captured"):
                    best_numa_maps = nm
            if not best_numastat.get("captured") or iter_idx % 20 == 0:
                ns = capture_numastat(proc.pid)
                if ns.get("captured"):
                    best_numastat = ns
            iter_idx += 1
            stop_event.wait(sample_interval_s)

    t_samp = threading.Thread(target=_sampler, daemon=True)
    t_samp.start()

    timed_out = False
    if timeout_s is not None:
        def _killer() -> None:
            nonlocal timed_out
            if not stop_event.wait(timeout_s):
                timed_out = True
                try:
                    proc.kill()
                except Exception:
                    pass
        t_kill = threading.Thread(target=_killer, daemon=True)
        t_kill.start()
    else:
        t_kill = None

    _, wait_status, rusage = os.wait4(proc.pid, 0)
    t1 = time.monotonic()
    stop_event.set()
    proc.returncode = _wait4_exitcode(wait_status)

    t_samp.join(timeout=2.0)
    t_out.join(timeout=5.0)
    t_err.join(timeout=5.0)
    if t_in is not None:
        t_in.join(timeout=2.0)
    if t_kill is not None:
        t_kill.join(timeout=1.0)

    stdout_text = b"".join(stdout_chunks).decode("utf-8", errors="replace")
    stderr_text = b"".join(stderr_chunks).decode("utf-8", errors="replace")

    if log_prefix:
        os.makedirs(os.path.dirname(log_prefix), exist_ok=True)
        with open(f"{log_prefix}.stdout.log", "w") as f:
            f.write(stdout_text)
        with open(f"{log_prefix}.stderr.log", "w") as f:
            f.write(stderr_text)
        if best_numa_maps.get("captured"):
            with open(f"{log_prefix}.numa_maps.txt", "w") as f:
                f.write(best_numa_maps.get("raw_text", ""))
        if best_numastat.get("captured"):
            with open(f"{log_prefix}.numastat.txt", "w") as f:
                f.write(best_numastat.get("raw_text", ""))
        with open(f"{log_prefix}.proc_status.json", "w") as f:
            json.dump(best_status, f, indent=2, sort_keys=True)

    placement = verify_numa_placement(affinity_meta, best_status, best_numa_maps, best_numastat)
    if require_placement and not placement["ok"]:
        raise RuntimeError(f"Fail-closed NUMA/CPU placement error: {placement['issues']}")

    vmhwm_kb = best_status.get("VmHWM_kb")
    maxrss_kb = int(rusage.ru_maxrss)
    peak_rss_kb = max(vmhwm_kb or 0, maxrss_kb)

    return {
        "returncode": proc.returncode,
        "timed_out": timed_out,
        "cmd": full_cmd,
        "cmd_shell": " ".join(shlex.quote(c) for c in full_cmd),
        "wall_s": t1 - t0,
        "cpu_user_s": float(rusage.ru_utime),
        "cpu_sys_s": float(rusage.ru_stime),
        "cpu_total_s": float(rusage.ru_utime + rusage.ru_stime),
        "ru_maxrss_kb": maxrss_kb,
        "vmhwm_kb": vmhwm_kb,
        "vmrss_kb": best_status.get("VmRSS_kb"),
        "peak_rss_kb": peak_rss_kb,
        "affinity": affinity_meta,
        "proc_status": best_status,
        "numa_node_pages": best_numa_maps.get("node_pages", {}),
        "anon_node_pages": best_numa_maps.get("anon_node_pages", {}),
        "numastat_totals_mb": best_numastat.get("totals_mb", {}),
        "placement_check": placement,
        "idle_check": idle_info,
        "stdout": stdout_text,
        "stderr": stderr_text,
    }


def run_pinned_duckdb_interactive(
    cmd: Sequence[str],
    script_body: str,
    sentinel: str = "===TIMED_DONE===",
    affinity_mode: str = "64c_1sock",
    threads: Optional[int] = None,
    topo: Optional[CpuTopology] = None,
    env: Optional[Dict[str, str]] = None,
    cwd: Optional[str] = None,
    log_prefix: Optional[str] = None,
    check_idle: bool = True,
    allow_busy: bool = False,
    allowed_pids: Optional[Set[int]] = None,
    timeout_s: float = 900.0,
    use_cpunodebind_only: bool = False,
    require_placement: bool = True,
    active_obs_sql: Optional[str] = None,
    min_active_ms: float = 160.0,
) -> Dict[str, Any]:
    """Interactive DuckDB runner with 4-artifact steady bundle + active-execution
    timestamped worker observation (`t_active_begin <= t_active_sample <= t_active_end`,
    >= 1 R(running) thread, all TIDs inside pinned CPU mask).
    """
    if topo is None:
        topo = discover_topology()

    idle_info = None
    if check_idle:
        idle_info = check_server_idleness(allow_busy=allow_busy, allowed_pids=allowed_pids)

    numactl_prefix, affinity_meta = build_numactl_cmd(
        affinity_mode,
        topo=topo,
        threads=threads,
        use_cpunodebind_only=use_cpunodebind_only,
    )
    expected_threads = int(affinity_meta["threads"])
    full_cmd = numactl_prefix + list(cmd)
    proc_env = os.environ.copy()
    if env:
        proc_env.update(env)

    t0 = time.monotonic()
    proc = subprocess.Popen(
        full_cmd,
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        env=proc_env,
        cwd=cwd,
        bufsize=0,
    )

    stderr_chunks: List[bytes] = []

    def _drain_err() -> None:
        assert proc.stderr is not None
        try:
            while True:
                data = proc.stderr.read(65536)
                if not data:
                    break
                stderr_chunks.append(data)
        finally:
            try:
                proc.stderr.close()
            except Exception:
                pass

    t_err = threading.Thread(target=_drain_err, daemon=True)
    t_err.start()

    timed_out = False
    done_event = threading.Event()

    def _killer() -> None:
        nonlocal timed_out
        if not done_event.wait(timeout_s):
            timed_out = True
            try:
                proc.kill()
            except Exception:
                pass

    t_kill = threading.Thread(target=_killer, daemon=True)
    t_kill.start()

    assert proc.stdin is not None and proc.stdout is not None
    payload = script_body
    if not payload.endswith("\n"):
        payload += "\n"
    payload += f"SELECT '{sentinel}';\n"
    proc.stdin.write(payload.encode("utf-8"))
    proc.stdin.flush()

    stdout_lines: List[str] = []
    saw_sentinel = False
    while True:
        raw_ln = proc.stdout.readline()
        if not raw_ln:
            break
        ln_str = raw_ln.decode("utf-8", errors="replace")
        if sentinel in ln_str:
            saw_sentinel = True
            break
        stdout_lines.append(ln_str)

    active_obs_payload: Optional[Dict[str, Any]] = None
    active_numa_maps: Optional[Dict[str, Any]] = None
    active_numastat: Optional[Dict[str, Any]] = None

    if saw_sentinel and active_obs_sql:
        rep_times = [
            float(m.group(1))
            for ln in stdout_lines
            for m in [re.search(r"Run Time \(s\):\s+real\s+([0-9.eE+-]+)", ln)]
            if m
        ]
        est_s = max(rep_times[-1] if rep_times else 0.005, 0.001)
        n_obs = max(5, min(80, int((min_active_ms / 1000.0) / est_s) + 1))

        for _attempt in range(4):
            obs_script = (
                ".timer off\n"
                "SELECT '===ACTIVE_OBS_BEGIN===';\n"
                + (active_obs_sql.rstrip().rstrip(";") + ";\n") * n_obs
                + "SELECT '===ACTIVE_OBS_DONE===';\n"
            )
            proc.stdin.write(obs_script.encode("utf-8"))
            proc.stdin.flush()

            saw_begin = False
            while True:
                raw_ln = proc.stdout.readline()
                if not raw_ln:
                    break
                ln_s = raw_ln.decode("utf-8", errors="replace")
                if "===ACTIVE_OBS_BEGIN===" in ln_s:
                    saw_begin = True
                    break

            if not saw_begin:
                break

            t_active_begin_utc = utc_now_iso_us()
            m_begin = time.monotonic_ns()
            active_stop = threading.Event()
            samples: List[Dict[str, Any]] = []

            def _active_sampler() -> None:
                while not active_stop.is_set():
                    ts_utc = utc_now_iso_us()
                    m_s = time.monotonic_ns()
                    ts_list = read_task_statuses(proc.pid)
                    nm = parse_numa_maps(proc.pid)
                    ns = capture_numastat(proc.pid)
                    m_after = time.monotonic_ns()
                    r_tids = [int(t["tid"]) for t in ts_list if str(t.get("State", "")).startswith("R")]
                    samples.append({
                        "t_utc": ts_utc,
                        "m_start": m_s,
                        "m_end": m_after,
                        "tasks": ts_list,
                        "running_tids": r_tids,
                        "numa_maps": nm,
                        "numastat": ns,
                    })
                    if len(ts_list) >= expected_threads and len(r_tids) >= 1 and nm.get("captured") and ns.get("captured"):
                        active_stop.wait(0.012)
                    else:
                        active_stop.wait(0.002)

            t_act = threading.Thread(target=_active_sampler, daemon=True)
            t_act.start()

            while True:
                raw_ln = proc.stdout.readline()
                if not raw_ln:
                    break
                ln_s = raw_ln.decode("utf-8", errors="replace")
                if "===ACTIVE_OBS_DONE===" in ln_s:
                    break

            m_end = time.monotonic_ns()
            t_active_end_utc = utc_now_iso_us()
            active_stop.set()
            t_act.join(timeout=2.0)

            valid = [
                sp for sp in samples
                if m_begin <= sp["m_start"] <= sp["m_end"] <= m_end
                and len(sp["tasks"]) >= expected_threads
                and len(sp["running_tids"]) >= 1
                and sp["numa_maps"].get("captured")
                and sp["numastat"].get("captured")
            ]
            if valid:
                chosen = max(valid, key=lambda sp: len(sp["running_tids"]))
                active_obs_payload = {
                    "t_active_begin_utc": t_active_begin_utc,
                    "t_active_sample_utc": chosen["t_utc"],
                    "t_active_end_utc": t_active_end_utc,
                    "active_window_ms": round((m_end - m_begin) / 1e6, 3),
                    "active_obs_reps": n_obs,
                    "expected_threads": expected_threads,
                    "task_count": len(chosen["tasks"]),
                    "running_task_count": len(chosen["running_tids"]),
                    "running_tids": chosen["running_tids"],
                    "tasks": chosen["tasks"],
                }
                active_numa_maps = chosen["numa_maps"]
                active_numastat = chosen["numastat"]
                break
            n_obs = min(200, max(n_obs * 2, 12))

        if active_obs_payload is None:
            raise RuntimeError(
                f"Failed to capture active-execution DuckDB sample inside [t_active_begin, t_active_end] with >= {expected_threads} threads and >= 1 R thread"
            )

    proc_status = read_proc_status(proc.pid)
    task_statuses = read_task_statuses(proc.pid)
    numa_maps = parse_numa_maps(proc.pid)
    numastat_info = capture_numastat(proc.pid)

    try:
        proc.stdin.write(b".quit\n")
        proc.stdin.flush()
        proc.stdin.close()
    except BrokenPipeError:
        pass

    rest_stdout = proc.stdout.read().decode("utf-8", errors="replace")
    try:
        proc.stdout.close()
    except Exception:
        pass

    _, wait_status, rusage = os.wait4(proc.pid, 0)
    t1 = time.monotonic()
    done_event.set()
    proc.returncode = _wait4_exitcode(wait_status)

    t_err.join(timeout=5.0)
    t_kill.join(timeout=1.0)

    stdout_text = "".join(stdout_lines) + rest_stdout
    stderr_text = b"".join(stderr_chunks).decode("utf-8", errors="replace")

    if log_prefix:
        os.makedirs(os.path.dirname(log_prefix), exist_ok=True)
        with open(f"{log_prefix}.stdout.log", "w") as f:
            f.write(stdout_text)
        with open(f"{log_prefix}.stderr.log", "w") as f:
            f.write(stderr_text)
        if numa_maps.get("captured"):
            with open(f"{log_prefix}.numa_maps.txt", "w") as f:
                f.write(numa_maps.get("raw_text", ""))
        if numastat_info.get("captured"):
            with open(f"{log_prefix}.numastat.txt", "w") as f:
                f.write(numastat_info.get("raw_text", ""))
        with open(f"{log_prefix}.proc_status.json", "w") as f:
            json.dump(proc_status, f, indent=2, sort_keys=True)
        with open(f"{log_prefix}.task_status.json", "w") as f:
            json.dump(task_statuses, f, indent=2, sort_keys=True)
        if active_obs_payload is not None:
            with open(f"{log_prefix}.active_task_status.json", "w") as f:
                json.dump(active_obs_payload, f, indent=2, sort_keys=True)

    if not saw_sentinel and proc.returncode == 0:
        raise RuntimeError(f"DuckDB interactive session ended without sentinel {sentinel}")

    placement = verify_numa_placement(affinity_meta, proc_status, numa_maps, numastat_info, task_statuses=task_statuses)
    if active_obs_payload is not None:
        active_placement = verify_numa_placement(
            affinity_meta,
            proc_status,
            active_numa_maps or numa_maps,
            active_numastat or numastat_info,
            task_statuses=active_obs_payload["tasks"],
        )
        if not active_placement["ok"]:
            raise RuntimeError(f"Fail-closed active NUMA/CPU placement error: {active_placement['issues']}")
        placement["active_observation"] = {
            "t_active_begin_utc": active_obs_payload["t_active_begin_utc"],
            "t_active_sample_utc": active_obs_payload["t_active_sample_utc"],
            "t_active_end_utc": active_obs_payload["t_active_end_utc"],
            "active_window_ms": active_obs_payload["active_window_ms"],
            "active_task_count": active_obs_payload["task_count"],
            "running_task_count": active_obs_payload["running_task_count"],
            "ok": active_placement["ok"],
        }

    if require_placement and not placement["ok"]:
        raise RuntimeError(f"Fail-closed NUMA/CPU placement error: {placement['issues']}")

    vmhwm_kb = proc_status.get("VmHWM_kb")
    maxrss_kb = int(rusage.ru_maxrss)
    peak_rss_kb = max(vmhwm_kb or 0, maxrss_kb)

    return {
        "returncode": proc.returncode,
        "timed_out": timed_out,
        "cmd": full_cmd,
        "cmd_shell": " ".join(shlex.quote(c) for c in full_cmd),
        "wall_s": t1 - t0,
        "cpu_user_s": float(rusage.ru_utime),
        "cpu_sys_s": float(rusage.ru_stime),
        "cpu_total_s": float(rusage.ru_utime + rusage.ru_stime),
        "ru_maxrss_kb": maxrss_kb,
        "vmhwm_kb": vmhwm_kb,
        "vmrss_kb": proc_status.get("VmRSS_kb"),
        "peak_rss_kb": peak_rss_kb,
        "affinity": affinity_meta,
        "proc_status": proc_status,
        "numa_node_pages": numa_maps.get("node_pages", {}),
        "anon_node_pages": numa_maps.get("anon_node_pages", {}),
        "numastat_totals_mb": numastat_info.get("totals_mb", {}),
        "placement_check": placement,
        "active_observation": active_obs_payload,
        "idle_check": idle_info,
        "stdout": stdout_text,
        "stderr": stderr_text,
    }


def _quantile_sorted(sorted_vals: Sequence[float], q: float) -> float:
    n = len(sorted_vals)
    if n == 0:
        return float("nan")
    if n == 1:
        return float(sorted_vals[0])
    pos = q * (n - 1)
    lo = int(pos)
    hi = min(lo + 1, n - 1)
    frac = pos - lo
    return sorted_vals[lo] * (1.0 - frac) + sorted_vals[hi] * frac


def compute_stats(values: Sequence[float]) -> Dict[str, Any]:
    clean = sorted(float(v) for v in values)
    n = len(clean)
    if n == 0:
        return {
            "n": 0,
            "median": None,
            "iqr": None,
            "q25": None,
            "q75": None,
            "min": None,
            "max": None,
            "mean": None,
        }
    q25 = _quantile_sorted(clean, 0.25)
    med = statistics.median(clean)
    q75 = _quantile_sorted(clean, 0.75)
    return {
        "n": n,
        "median": med,
        "iqr": q75 - q25,
        "q25": q25,
        "q75": q75,
        "min": clean[0],
        "max": clean[-1],
        "mean": statistics.mean(clean),
    }


def paired_launch_ratio_stats(
    vals_a_by_launch: Sequence[Sequence[float]],
    vals_b_by_launch: Sequence[Sequence[float]],
    invert: bool = False,
) -> Dict[str, Any]:
    """Compute BOTH distinct population estimands across n>=2 randomized launch blocks:
      1. Primary: launch-block median of per-block ratios s_b + exact complete-enumeration
         percentile-bootstrap 95% median CI (n^n resamples; 5^5=3,125 for n=5) +
         observed [min, max] range (disclosing finite-sample coverage 1 - 2/2^n = 93.75% for n=5).
      2. Supplementary: geometric mean exp(mean(ln s_b)) and 95% Student-t GM CI
         exp(mean(ln s_b) +/- t_{0.975, n-1} * sd(ln s_b) / sqrt(n)).
    """
    if len(vals_a_by_launch) != len(vals_b_by_launch) or len(vals_a_by_launch) < 2:
        raise ValueError("Need >= 2 matched launch blocks for paired ratio stats")
    n = len(vals_a_by_launch)
    df = n - 1
    if df not in T_CRIT_95_BY_DF:
        raise ValueError(f"Unsupported df={df} in T_CRIT_95_BY_DF")
    t_crit = T_CRIT_95_BY_DF[df]

    ratios: List[float] = []
    deltas: List[float] = []
    log_ratios: List[float] = []
    for va, vb in zip(vals_a_by_launch, vals_b_by_launch):
        ma = statistics.median(va)
        mb = statistics.median(vb)
        r = (ma / mb) if invert else (mb / ma)
        d = (ma - mb) if invert else (mb - ma)
        ratios.append(r)
        deltas.append(d)
        log_ratios.append(math.log(r))

    if n <= 6:
        boot_meds = sorted(
            statistics.median(ratios[idx] for idx in combo)
            for combo in itertools.product(range(n), repeat=n)
        )
        boot_deltas = sorted(
            statistics.median(deltas[idx] for idx in combo)
            for combo in itertools.product(range(n), repeat=n)
        )
    else:
        import random as _random
        rng = _random.Random(20261213)
        boot_meds = sorted(
            statistics.median(ratios[rng.randrange(n)] for _ in range(n))
            for _ in range(10000)
        )
        boot_deltas = sorted(
            statistics.median(deltas[rng.randrange(n)] for _ in range(n))
            for _ in range(10000)
        )

    boot_ci_lo = _quantile_sorted(boot_meds, 0.025)
    boot_ci_hi = _quantile_sorted(boot_meds, 0.975)
    boot_delta_ci_lo = _quantile_sorted(boot_deltas, 0.025)
    boot_delta_ci_hi = _quantile_sorted(boot_deltas, 0.975)
    minmax_cov = 1.0 - (2.0 / (2.0 ** n))

    mean_log = statistics.mean(log_ratios)
    sd_log = statistics.stdev(log_ratios)
    half = t_crit * sd_log / math.sqrt(n)
    return {
        "n_launches": n,
        "df": df,
        "t_crit_95": t_crit,
        "block_ratios": ratios,
        "block_deltas": deltas,
        "log_ratios": log_ratios,
        "block_median_ratio": statistics.median(ratios),
        "ratio_min": min(ratios),
        "ratio_max": max(ratios),
        "finite_sample_minmax_coverage": minmax_cov,
        "boot_enum_count": len(boot_meds),
        "boot_is_exact": (n <= 6),
        "boot_resampling_kind": ("exact_complete_enumeration" if n <= 6 else "seeded_bootstrap_10000"),
        "boot_median_ci_lo": boot_ci_lo,
        "boot_median_ci_hi": boot_ci_hi,
        "gm_ratio": math.exp(mean_log),
        "gm_ci_lo": math.exp(mean_log - half),
        "gm_ci_hi": math.exp(mean_log + half),
        "log_ratio_mean": mean_log,
        "log_ratio_sd": sd_log,
        "delta_median": statistics.median(deltas),
        "delta_min": min(deltas),
        "delta_max": max(deltas),
        "boot_delta_ci_lo": boot_delta_ci_lo,
        "boot_delta_ci_hi": boot_delta_ci_hi,
    }


def classify_h1_equivalence(st: Optional[Dict[str, Any]], lo: float = 0.95, hi: float = 1.05) -> str:
    """Classify H1 CPU-ratio contrast against [lo, hi] using ONLY SPEC §1.2
    (launch-block median + nominal 95% bootstrap median CI).
    Returns INVALID if any required inferential field is missing or non-finite.
    """
    if not isinstance(st, dict):
        return "INVALID"
    req_keys = (
        "n_launches",
        "block_median_ratio",
        "boot_median_ci_lo",
        "boot_median_ci_hi",
        "ratio_min",
        "ratio_max",
        "boot_enum_count",
    )
    vals: Dict[str, float] = {}
    for k in req_keys:
        v = st.get(k)
        if v is None or isinstance(v, bool):
            return "INVALID"
        try:
            fv = float(v)
        except (TypeError, ValueError):
            return "INVALID"
        if not math.isfinite(fv):
            return "INVALID"
        vals[k] = fv
    if vals["n_launches"] < 1 or vals["boot_enum_count"] < 1:
        return "INVALID"
    med = vals["block_median_ratio"]
    b_lo = vals["boot_median_ci_lo"]
    b_hi = vals["boot_median_ci_hi"]
    if b_lo > b_hi or vals["ratio_min"] > vals["ratio_max"]:
        return "INVALID"
    if lo <= med <= hi:
        if lo <= b_lo and b_hi <= hi:
            return "EQUIV_PASS"
        return "INCONCLUSIVE"
    return "DEPARTURE"


def _extract_batch_len_sig(cnt: Dict[str, Any]) -> Optional[Tuple[Any, ...]]:
    """Extract batch-length distribution signature (top-level + per-boundary histograms) when emitted."""
    keys = (
        "consumer_entry_batch_len_min",
        "consumer_entry_batch_len_max",
        "consumer_entry_batch_len_p50",
        "consumer_entry_batch_len_p95",
        "batch_len_min",
        "batch_len_max",
        "batch_len_p50",
    )
    found: List[Any] = [cnt.get(k) for k in keys if k in cnt]
    if isinstance(cnt.get("consumer_entry_batch_len_hist"), dict):
        found.append(tuple(sorted(cnt["consumer_entry_batch_len_hist"].items())))
    evs = cnt.get("operator_boundary_events")
    if isinstance(evs, list) and evs:
        sig = []
        for ev in evs:
            if isinstance(ev, dict) and ev.get("boundary") in ("consumer_entry", "op_input", "operator_input"):
                hist_t = tuple(sorted(ev["batch_len_hist"].items())) if isinstance(ev.get("batch_len_hist"), dict) else None
                sig.append((
                    ev.get("pipeline_id"),
                    ev.get("operator_name"),
                    ev.get("boundary"),
                    ev.get("column"),
                    ev.get("chunks"),
                    ev.get("batch_len_min"),
                    ev.get("batch_len_max"),
                    ev.get("batch_len_p50"),
                    ev.get("batch_len_p95"),
                    hist_t,
                ))
        if sig:
            found.append(tuple(sorted(sig)))
    if found:
        return tuple(found)
    return None


def _extract_codec_and_branch_sig(cnt: Dict[str, Any]) -> Tuple[Any, ...]:
    return (
        int(cnt.get("codec_dict_vector_outputs", 0)),
        int(cnt.get("codec_flat_vector_outputs", 0)),
        int(cnt.get("branch_select_scan_slice_dict", 0)),
        int(cnt.get("branch_select_to_dict_vector", 0)),
        int(cnt.get("branch_select_fallback_select", 0)),
        int(cnt.get("branch_select_sparse_copy_strings", 0)),
        int(cnt.get("scan_dict_vector_calls", 0)),
        int(cnt.get("scan_flat_vector_calls", 0)),
    )


def classify_reorg_regime(
    mode_a: str,
    mode_b: str,
    ca_cnt: Optional[Dict[str, Any]],
    cb_cnt: Optional[Dict[str, Any]],
) -> str:
    """Codex B2 strict mechanistic classification into:
    - inactive_noop
    - pure_flat_to_flat_compaction
    - pure_rep_only_matched_builds (strict: matched eb, dec, chunks, batch_len_hist, AND codec/branch outputs)
    - rep_and_codec_changed_matched_batching (matched chunks & batch_len_hist, but codec/branch outputs change)
    - mixed_rep_and_batching
    """
    if not ca_cnt or not cb_cnt:
        if mode_a == "off" and mode_b == "flat_compact":
            return "pure_flat_to_flat_compaction_pending_diag"
        if {mode_a, mode_b} == {"dict_preserve", "dict_build_flatten"}:
            return "pure_rep_only_matched_builds_pending_diag"
        return "mixed_rep_and_batching_pending_diag"

    eb_a = int(ca_cnt.get("ensure_dict_builds", 0))
    eb_b = int(cb_cnt.get("ensure_dict_builds", 0))
    dec_a = int(ca_cnt.get("dict_entries_decoded", 0))
    dec_b = int(cb_cnt.get("dict_entries_decoded", 0))
    dv_a = int(ca_cnt.get("consumer_entry_varchar_dict_vectors", 0))
    dv_b = int(cb_cnt.get("consumer_entry_varchar_dict_vectors", 0))
    fv_a = int(ca_cnt.get("consumer_entry_varchar_flat_vectors", 0))
    fv_b = int(cb_cnt.get("consumer_entry_varchar_flat_vectors", 0))
    chunks_a = int(ca_cnt.get("consumer_entry_chunks", dv_a + fv_a))
    chunks_b = int(cb_cnt.get("consumer_entry_chunks", dv_b + fv_b))
    rc_a = int(ca_cnt.get("reorg_batches_compacted", 0))
    rc_b = int(cb_cnt.get("reorg_batches_compacted", 0))
    fdv_a = int(ca_cnt.get("flatten_dict_varchar_calls", 0))
    fdv_b = int(cb_cnt.get("flatten_dict_varchar_calls", 0))
    flt_a = int(ca_cnt.get("flatten_calls", 0))
    flt_b = int(cb_cnt.get("flatten_calls", 0))
    codec_a = _extract_codec_and_branch_sig(ca_cnt)
    codec_b = _extract_codec_and_branch_sig(cb_cnt)
    bl_a = _extract_batch_len_sig(ca_cnt)
    bl_b = _extract_batch_len_sig(cb_cnt)
    batch_len_match = True if (bl_a is None and bl_b is None) else (bl_a == bl_b)

    if (
        rc_a == 0
        and rc_b == 0
        and fdv_a == 0
        and fdv_b == 0
        and flt_a == flt_b
        and eb_a == eb_b
        and dec_a == dec_b
        and dv_a == dv_b
        and fv_a == fv_b
        and chunks_a == chunks_b
        and batch_len_match
        and codec_a == codec_b
    ):
        return "inactive_noop"

    if (
        dv_a == 0
        and dv_b == 0
        and eb_a == eb_b
        and dec_a == dec_b
        and fdv_a == fdv_b
        and codec_a == codec_b
        and ((rc_a > 0) != (rc_b > 0) or rc_a != rc_b)
    ):
        return "pure_flat_to_flat_compaction"

    if (
        rc_a == 0
        and rc_b == 0
        and eb_a == eb_b
        and dec_a == dec_b
        and chunks_a == chunks_b
        and batch_len_match
        and codec_a == codec_b
        and ((dv_a > 0 and dv_b == 0) or (dv_b > 0 and dv_a == 0))
    ):
        return "pure_rep_only_matched_builds"

    if (
        rc_a == 0
        and rc_b == 0
        and chunks_a == chunks_b
        and batch_len_match
        and codec_a != codec_b
    ):
        return "rep_and_codec_changed_matched_batching"

    return "mixed_rep_and_batching"


def archive_existing_paths(paths: Sequence[str], log_dir: str, tag: str) -> Optional[str]:
    """Non-destructively move any existing files or directories into logs/_archive/<tag>_<utc>/ instead of deleting history."""
    existing = [p for p in paths if os.path.exists(p)]
    if not existing:
        return None
    ts = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    dest_dir = os.path.join(log_dir, "_archive", f"{tag}_{ts}")
    if os.path.exists(dest_dir):
        ts = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S_%fZ")
        dest_dir = os.path.join(log_dir, "_archive", f"{tag}_{ts}")
    os.makedirs(dest_dir, exist_ok=True)
    for fp in existing:
        shutil.move(fp, os.path.join(dest_dir, os.path.basename(fp)))
    return dest_dir


METRICS_CSV_COLUMNS = [
    "block",
    "query_id",
    "engine",
    "build",
    "variant",
    "reorg_mode",
    "affinity_mode",
    "threads",
    "launches",
    "reps_per_launch",
    "warmups_per_launch",
    "total_timed_reps",
    "wall_median_ms",
    "wall_iqr_ms",
    "wall_min_ms",
    "wall_max_ms",
    "cpu_median_ms",
    "cpu_iqr_ms",
    "wait4_cpu_median_ms",
    "peak_rss_mb_max",
    "peak_rss_mb_median",
    "result_signature",
    "correctness_ok",
    "placement_ok",
    "notes_json",
]


def upsert_batch1_metrics_csv(csv_path: str, block: str, new_rows: List[Dict[str, Any]]) -> None:
    os.makedirs(os.path.dirname(csv_path), exist_ok=True)
    preserved: List[Dict[str, Any]] = []
    if os.path.exists(csv_path):
        with open(csv_path, "r", newline="") as f:
            reader = csv.DictReader(f)
            for row in reader:
                if row.get("block") != block:
                    preserved.append(row)

    if os.path.exists(csv_path):
        archive_log_dir = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(csv_path))), "logs")
        archive_existing_paths([csv_path], archive_log_dir, f"metrics_csv_upsert_{block}")

    all_rows = preserved + new_rows
    tmp_path = f"{csv_path}.tmp.{os.getpid()}"
    with open(tmp_path, "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=METRICS_CSV_COLUMNS, extrasaction="ignore")
        writer.writeheader()
        for r in all_rows:
            writer.writerow({k: r.get(k, "") for k in METRICS_CSV_COLUMNS})
    os.replace(tmp_path, csv_path)


def parse_duckdb_timer_blocks(stdout_text: str, tag_prefix: str = "__B1_TAG__ ") -> List[Dict[str, Any]]:
    """Parse DuckDB CLI `.timer on [6]` output blocks (`Run Time (s): real X user Y sys Z`)."""
    records: List[Dict[str, Any]] = []
    current_tag: Optional[str] = None
    data_lines: List[str] = []
    timer_re = re.compile(
        r"Run Time \(s\):\s+real\s+([0-9.eE+-]+)\s+user\s+([0-9.eE+-]+)\s+sys\s+([0-9.eE+-]+)"
    )

    for ln in stdout_text.splitlines():
        if ln.startswith(tag_prefix):
            current_tag = ln[len(tag_prefix) :].strip()
            data_lines = []
            continue
        m = timer_re.search(ln)
        if m and current_tag is not None:
            real_s = float(m.group(1))
            user_s = float(m.group(2))
            sys_s = float(m.group(3))
            records.append(
                {
                    "tag": current_tag,
                    "real_s": real_s,
                    "user_s": user_s,
                    "sys_s": sys_s,
                    "cpu_s": user_s + sys_s,
                    "output_lines": [x for x in data_lines if x.strip()],
                }
            )
            current_tag = None
            data_lines = []
        elif current_tag is not None:
            data_lines.append(ln)
    return records


def parse_fullv1_diag_json_lines(stderr_text: str) -> List[Dict[str, Any]]:
    out: List[Dict[str, Any]] = []
    prefix = "FULLV1_DIAG_JSON:"
    for ln in stderr_text.splitlines():
        if ln.startswith(prefix):
            out.append(json.loads(ln[len(prefix) :].strip()))
    return out


def write_json(path: str, payload: Any) -> None:
    os.makedirs(os.path.dirname(path), exist_ok=True)
    tmp_path = f"{path}.tmp.{os.getpid()}"
    with open(tmp_path, "w") as f:
        json.dump(payload, f, indent=2, sort_keys=True)
    os.replace(tmp_path, path)


if __name__ == "__main__":
    topo = discover_topology()
    _, m1 = build_numactl_cmd("64c_1sock", topo=topo)
    _, m2 = build_numactl_cmd("64c_2sock", topo=topo)
    _, m3 = build_numactl_cmd("8c_l3_0", topo=topo)
    print(json.dumps({"l3_0": topo.l3_0_physical_cpus, "64c_1sock": m1, "64c_2sock": m2, "8c_l3_0": m3}, indent=2))


def parse_numa_maps_file(path: str) -> Dict[str, Any]:
    node_pages: Dict[int, int] = {}
    anon_node_pages: Dict[int, int] = {}
    anon_node_kb: Dict[int, int] = {}
    file_node_pages: Dict[int, int] = {}
    file_node_kb: Dict[int, int] = {}
    line_count = 0
    try:
        with open(path, "r") as f:
            for ln in f:
                line_count += 1
                is_anon = (" anon=" in ln)
                m_ps = re.search(r"\bkernelpagesize_kB=(\d+)\b", ln)
                page_kb = int(m_ps.group(1)) if m_ps else 4
                for m in re.finditer(r"\bN(\d+)=(\d+)\b", ln):
                    node = int(m.group(1))
                    pages = int(m.group(2))
                    kb = pages * page_kb
                    node_pages[node] = node_pages.get(node, 0) + pages
                    if is_anon:
                        anon_node_pages[node] = anon_node_pages.get(node, 0) + pages
                        anon_node_kb[node] = anon_node_kb.get(node, 0) + kb
                    else:
                        file_node_pages[node] = file_node_pages.get(node, 0) + pages
                        file_node_kb[node] = file_node_kb.get(node, 0) + kb
    except (FileNotFoundError, PermissionError):
        return {"captured": False, "node_pages": {}, "anon_node_pages": {}, "anon_node_kb": {}, "file_node_pages": {}, "file_node_kb": {}, "line_count": 0}
    return {
        "captured": line_count > 0,
        "node_pages": node_pages,
        "anon_node_pages": anon_node_pages,
        "anon_node_kb": anon_node_kb,
        "file_node_pages": file_node_pages,
        "file_node_kb": file_node_kb,
        "line_count": line_count,
    }


def parse_numastat_file(path: str) -> Dict[str, Any]:
    try:
        with open(path, "r") as f:
            txt = f.read()
        if not txt.strip():
            return {"captured": False, "raw_text": "", "totals_mb": {}}
        totals_mb: Dict[str, float] = {}
        nodes: List[int] = []
        for ln in txt.splitlines():
            s = ln.strip()
            if s.startswith("Node ") and "Total" in s:
                nodes = [int(m.group(1)) for m in re.finditer(r"Node\s+(\d+)", s)]
            elif s.startswith("Total "):
                nums = [float(x) for x in s.split()[1:]]
                for i, nd in enumerate(nodes):
                    if i < len(nums):
                        totals_mb[f"node_{nd}_mb"] = nums[i]
                if len(nums) > len(nodes):
                    totals_mb["total_mb"] = nums[len(nodes)]
        return {"captured": bool(totals_mb), "raw_text": txt, "totals_mb": totals_mb}
    except Exception as exc:
        return {"captured": False, "raw_text": str(exc), "totals_mb": {}}


def verify_placement_from_bundle(
    log_prefix: str,
    affinity_mode: str,
    threads: int,
    topo: Optional[CpuTopology] = None,
) -> Dict[str, Any]:
    """Reconstruct complete fail-closed placement_check dict (incl. integer task_count)
    from archived 4-artifact steady placement bundle files on disk."""
    _, affinity_meta = build_numactl_cmd(affinity_mode, topo=topo, threads=threads)
    proc_path = f"{log_prefix}.proc_status.json"
    task_path = f"{log_prefix}.task_status.json"
    numa_maps_path = f"{log_prefix}.numa_maps.txt"
    numastat_path = f"{log_prefix}.numastat.txt"
    with open(proc_path, "r") as f:
        proc_status = json.load(f)
    with open(task_path, "r") as f:
        task_statuses = json.load(f)
    numa_maps = parse_numa_maps_file(numa_maps_path)
    numastat_info = parse_numastat_file(numastat_path)
    return verify_numa_placement(affinity_meta, proc_status, numa_maps, numastat_info, task_statuses=task_statuses)
