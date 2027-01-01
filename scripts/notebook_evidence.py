# SPDX-License-Identifier: GPL-3.0-only
"""Partitioning, seed and output evidence for a small local workload.

    cargo build --locked --release --example local_workload
    python scripts/notebook_evidence.py OUTPUT_DIRECTORY [--seed SEED]
        [--adapter local] [--program target/release/examples/local_workload]

The Rust program plans and runs the workload. This script recomputes
ranges, seeds and task results from the written manifests in Python.
"""
import argparse
import hashlib
import json
from math import pi, sqrt
from pathlib import Path
import platform
import subprocess
import sys
import tempfile

ROOT = Path(__file__).resolve().parents[1]
PROGRAM = ROOT/"target/release/examples/local_workload"
SCHEMA = "gw-compute/workload-evidence/1"
ADAPTERS = ("local", "slurm", "htcondor")
ITEMS, PARTITIONS, BUDGETS = 100001, 8, (1, 2, 4)
MASK = 2**64-1


def _mix(z):
    z = (z ^ (z >> 30))*0xbf58476d1ce4e5b9 & MASK
    z = (z ^ (z >> 27))*0x94d049bb133111eb & MASK
    return z ^ (z >> 31)


def _inside(seed, items):
    """Number of points in the quarter disc, in exact integer arithmetic."""
    count = 0
    for _ in range(items):
        seed = seed+0x9e3779b97f4a7c15 & MASK
        bits = _mix(seed)
        count += (bits >> 32)**2+(bits & 0xffffffff)**2 < 2**64
    return count


def verify(directory):
    """Recompute a written workload. Return (checks, reduced result)."""
    directory = Path(directory)
    workload = json.loads((directory/"workload.json").read_text())
    execution = json.loads((directory/"execution.json").read_text())
    tasks = workload["tasks"]
    edges = [0]+[t["end"] for t in tasks]
    sizes = [t["end"]-t["start"] for t in tasks]
    expected = [_mix(_mix(workload["seed"])+i & MASK) for i in range(len(tasks))]
    wrong = total = 0
    for task, size, seed in zip(tasks, sizes, expected):
        try:
            output = json.loads((directory/task["output"]).read_text())
        except (OSError, ValueError):
            wrong += 1
            continue
        reference = {"schema": "gw-compute/task-output/1", "index": task["index"], "items": size,
                     "inside": _inside(seed, size)}
        wrong += output != reference
        total += output.get("inside", 0)
    items, inside = workload["items"], total
    checks = {
        "partition_errors": (sum(t["start"] != e for t, e in zip(tasks, edges))
                             + (edges[-1] != items)+(len(tasks) != workload["partitions"])
                             + (max(sizes)-min(sizes) > 1), 0),
        "seed_mismatches": (sum(int(t["seed"], 16) != e for t, e in zip(tasks, expected)), 0),
        "duplicate_seeds": (len(tasks)-len({t["seed"] for t in tasks}), 0),
        "output_mismatches": (wrong, 0),
        "incomplete_tasks": (sum(t["state"] != "completed" for t in execution["tasks"])
                             + abs(len(execution["tasks"])-len(tasks)), 0),
        "quarter_disc_standard_errors": (
            abs(inside/items-pi/4)/sqrt(pi/4*(1-pi/4)/items), 5.),
    }
    return checks, {"items": items, "inside": inside, "fraction": inside/items}


def _run(program, adapter, directory, seed, budget):
    return subprocess.run([str(program), "--adapter", adapter, str(directory), str(ITEMS),
                           str(PARTITIONS), str(seed), str(budget)],
                          stdout=subprocess.PIPE, stderr=subprocess.PIPE, universal_newlines=True)


def _digests(directory):
    """Digests of the files that do not contain timings."""
    return {p.relative_to(directory).as_posix(): hashlib.sha256(p.read_bytes()).hexdigest()
            for p in sorted(Path(directory).rglob("*.json"))
            if p.name not in ("execution.json", "evidence.json")}


def write(directory, seed=20270101, adapter="local", program=PROGRAM):
    """Write into a new directory; an existing one is never modified."""
    if not Path(program).is_file():
        raise FileNotFoundError("build the local_workload example first: "+str(program))
    directory = Path(directory)
    if directory.exists():
        raise FileExistsError(str(directory))
    available = json.loads(subprocess.run([str(program), "--adapters"], stdout=subprocess.PIPE,
                                          check=True, universal_newlines=True).stdout)
    done = _run(program, adapter, directory, seed, BUDGETS[-1])
    if done.returncode:
        raise RuntimeError(done.stderr.strip())
    checks, reduced = verify(directory)
    files = _digests(directory)
    with tempfile.TemporaryDirectory() as temporary:
        different = 0
        for budget in BUDGETS[:-1]:
            other = Path(temporary)/str(budget)
            if _run(program, adapter, other, seed, budget).returncode:
                raise RuntimeError("repeated run failed")
            different += _digests(other) != files
        checks["cpu_budget_mismatches"] = (different, 0)
        checks["unavailable_adapters_accepted"] = (sum(
            _run(program, name, Path(temporary)/name, seed, 1).returncode != 3
            or (Path(temporary)/name).exists()
            for name in ADAPTERS if not available[name]), 0)
    checks["existing_output_accepted"] = (
        int(_run(program, adapter, directory, seed, 1).returncode == 0 or _digests(directory) != files), 0)
    configuration = {"seed": seed, "adapter": adapter, "items": ITEMS, "partitions": PARTITIONS,
                     "cpu_budgets": list(BUDGETS)}
    evidence = {
        "schema": SCHEMA, "qualification": "numerical fixture", "configuration": configuration,
        "workload_sha256": files["workload.json"], "available_adapters": available,
        "environment": {
            "machine": platform.machine(), "system": sys.platform, "python": platform.python_version(),
            "rustc": subprocess.run(["rustc", "--version"], stdout=subprocess.PIPE, check=True,
                                    universal_newlines=True).stdout.strip()},
        "checks": {name: {"value": value, "limit": limit, "passed": bool(value <= limit)}
                   for name, (value, limit) in checks.items()},
        "result": reduced, "files_sha256": files,
    }
    evidence["passed"] = all(c["passed"] for c in evidence["checks"].values())
    (directory/"evidence.json").write_text(
        json.dumps(evidence, indent=2, sort_keys=True)+"\n", encoding="ascii")
    return evidence


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("directory", type=Path)
    parser.add_argument("--seed", type=int, default=20270101)
    parser.add_argument("--adapter", choices=ADAPTERS, default="local")
    parser.add_argument("--program", type=Path, default=PROGRAM)
    args = parser.parse_args(argv)
    evidence = write(args.directory, args.seed, args.adapter, args.program)
    print(json.dumps(evidence, indent=2, sort_keys=True))
    return 0 if evidence["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
