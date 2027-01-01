# Notebook interface

This page lists the GW-Compute interfaces that scientific notebooks can use, the evidence available for them and what remains unqualified. Notebooks call these functions; they do not reimplement them.

## Installation

GW-Compute has no published release. Pin a full commit SHA and record it with the notebook output:

```bash
git clone https://github.com/guillaumeboileaupro/GW-Compute.git && cd GW-Compute
git checkout <commit>
cargo build --locked --release --example local_workload
```

A Rust toolchain is required; the crate has no dependency. The evidence script needs Python 3.8 or later and no package.

## Reproducible evidence

```bash
python scripts/notebook_evidence.py results/gw-compute --seed 20270101
```

The command creates a new directory, prints the evidence and exits with status 1 if a check fails. It needs no network and less than one second. The example is small on purpose and uses at most four threads.

| File | Content |
| --- | --- |
| `workload.json` | Immutable plan, written before any task: operation, item count, partitions, seed, resources requested per task, and for each task its range, seed and output path; schema `gw-compute/workload/1` |
| `tasks/NNNN.json` | One output per task: `items` and `inside`; schema `gw-compute/task-output/1` |
| `execution.json` | Adapter, CPU budget, threads, enforced resources, state and time of each task; schema `gw-compute/execution/1` |
| `evidence.json` | Configuration, workload digest, available adapters, check values with limits, reduced result, file digests; schema `gw-compute/workload-evidence/1` |

| Check | Limit | Meaning |
| --- | --- | --- |
| Partition errors | 0 | The ranges cover every item once and their sizes differ by at most one |
| Seed mismatches, duplicate seeds | 0 | Task seeds follow the published rule and are distinct |
| Output mismatches | 0 | Every task result equals an independent Python calculation |
| Incomplete tasks | 0 | Every planned task is recorded as completed |
| CPU budget mismatches | 0 | Plan and outputs are identical with 1, 2 and 4 CPU cores |
| Quarter disc | 5 standard errors | The reduced fraction agrees with pi/4 |
| Existing output accepted | 0 | A second run into the same directory is refused and changes nothing |
| Unavailable adapters accepted | 0 | `slurm` and `htcondor` give an error and never run locally |

The plan and the task outputs are identical between runs. `execution.json` contains times, so it has no digest. 

## Supported interfaces

| Interface | Input | Output |
| --- | --- | --- |
| `gw_compute::JobResources::new` | CPU cores, memory in bytes, wall time in seconds, accelerators | Validated resource request |
| `gw_compute::workload::Workload` | Item count, partitions, seed, resources per task | Validated plan; `tasks()` gives range and seed of each task |
| `gw_compute::workload::{SplitMix64, mix64}` | 64-bit seed | Deterministic 64-bit integers |
| `gw_compute::workload::Adapter` | None | Names and availability of the execution targets |
| `local_workload --adapter local OUTPUT ITEMS PARTITIONS SEED CPU_BUDGET` | New output directory and integers | The manifests above. Exit status 2 for an invalid request, 3 for an unavailable adapter |
| `verify(directory)` in `scripts/notebook_evidence.py` | Written workload | Recomputed checks and reduced result |

Conventions: ranges are half-open, `start` to `end`. The seed of task i is `mix64(mix64(seed) + i)` modulo 2^64, written as 16 hexadecimal digits. Changing the number of partitions changes the seeds, so results are comparable only for the same plan. Files are published complete and read-only, and are never replaced.

**Scheduler adapters.** Only `local` is available in this version. Slurm and HTCondor are reported as unavailable, so this page gives no cluster instructions. They will be added with the adapters.

**Resources.** The local example limits the number of concurrent tasks to the CPU budget. It records the memory and wall-time requests but does not enforce them, as stated in `execution.json`.

## Qualification status and blockers

The evidence level is **numerical fixture**. Counting points in a quarter disc checks the planning and has no scientific content. Times are not performance results. All content is generated under GPL-3.0-only; no external data are used.

| Open item | Consequence for notebooks |
| --- | --- |
| COMP-02.1, local executor | No cancellation, restart, memory limit or wall-time limit |
| COMP-03.1, COMP-04.1, Slurm and HTCondor | No cluster submission or status |
| COMP-05.1, data placement and devices | No GPU task and no data transfer |
| COMP-01.1, artifact identity | Input datasets are not part of the plan yet |
