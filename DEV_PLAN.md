# GW-Compute - Development plan

## 1. COMP-01 - Define distributed job contracts

Specify immutable job IDs, resource requests, command arguments, input/output manifests and completion status.

**Deliverable:** implementation, documented interface, reproducible tests and validation evidence for this capability.

**Completion:** unit and integration checks pass; any applicable numerical accuracy and resource measurements are recorded.

## 2. COMP-02 - Implement local workload execution

Establish bounded CPU and memory scheduling, checkpointing, cancellation and reproducible job manifests.

**Deliverable:** implementation, documented interface, reproducible tests and validation evidence for this capability.

**Completion:** unit and integration checks pass; any applicable numerical accuracy and resource measurements are recorded.

## 3. COMP-03 - Implement Slurm adapter

Translate validated resource specifications into scheduler jobs; test submission, polling and cancellation with mocks and an authorized cluster.

**Deliverable:** implementation, documented interface, reproducible tests and validation evidence for this capability.

**Completion:** unit and integration checks pass; any applicable numerical accuracy and resource measurements are recorded.

## 4. COMP-04 - Implement HTCondor adapter

Translate job and resource contracts, queue state and recovery; verify with mock and controlled cluster tests.

**Deliverable:** implementation, documented interface, reproducible tests and validation evidence for this capability.

**Completion:** unit and integration checks pass; any applicable numerical accuracy and resource measurements are recorded.

## 5. COMP-05 - Add GPU resource and data placement policies

Schedule CUDA/ROCm jobs with explicit accelerator requirements, chunk placement and transfer accounting.

**Deliverable:** implementation, documented interface, reproducible tests and validation evidence for this capability.

**Completion:** unit and integration checks pass; any applicable numerical accuracy and resource measurements are recorded.

## 6. COMP-06 - Qualify distributed performance

Benchmark scaling, worker memory, scheduler overhead, recovery, numerical equivalence and provenance.

**Deliverable:** implementation, documented interface, reproducible tests and validation evidence for this capability.

**Completion:** unit and integration checks pass; any applicable numerical accuracy and resource measurements are recorded.

## Release sequence

1. Qualify the initial interface and independent synthetic fixtures.
2. Implement the domain-specific functionality and compare against documented references.
3. Integrate compatible dependency releases with contract tests.
4. Qualify Linux distribution artifacts and document limitations.

## Implementation sequence and acceptance

Own distributed execution, resource requests, task states and data movement. Scientific libraries provide tasks and artifacts; the engine does not define physics.

Start with contracts and independently runnable synthetic fixtures. Implement model families in isolation; integrate only compatible interfaces. Run scientific reference comparisons separately from software checks.

| Checkpoint | Parent | Work | Acceptance evidence |
| --- | --- | --- | --- |
| COMP-01.1 | COMP-01 | Define job and artifact identity | Validate declared inputs, output schema versions, partition IDs and resource constraints. Test deterministic identity and incompatible inputs. |
| COMP-02.1 | COMP-02 | Design a bounded-memory local executor | Implement resource-aware scheduling, atomic result commit, cancellation and restart with failed/partial task fixtures. |
| COMP-03.1 | COMP-03 | Develop Slurm execution contract | Test submission and state mapping with a local mock, dependency failures, preemption, logs and resumable output. |
| COMP-04.1 | COMP-04 | Develop HTCondor execution contract | Test queue/state mapping, resource specification, retries, transfer manifest and interrupted job recovery. |
| COMP-05.1 | COMP-05 | Develop data placement and device limits | Test partition placement, host/device memory budgets, no-GPU fallback, duplicate task prevention and transfer accounting. |

Record the exact test command, input/model versions, expected quantities and tolerance rationale in the validation documentation. Mark a checkpoint complete only when its required evidence exists.

## Native production gate

Rust-first production on Linux; independent C++20 scientific and CUDA/ROCm backends where justified. Python is a reference, notebook/CLI interface or framework-specific adapter, not the sole production engine. PyO3 binds Rust and pybind11 binds C++; common versioned data contracts, parallel CPU and distributed Slurm/HTCondor task design are required from the start. No unconditional CUDA dependency or silent backend fallback.

Own Rust orchestration, bounded local CPU/GPU jobs, distributed task contracts and independent Slurm/HTCondor adapters. Keep native kernels and source data out of scheduler code.

1. Inventory validated reference kernels and boundary contracts.
2. Implement independent Rust production libraries and C++ scientific/GPU kernels by demonstrated need; expose safe PyO3/pybind11 adapters.
3. Compare against Python/reference physics using versioned constants, data, seeds and tolerances.
4. Measure parallel scaling, memory, deterministic CPU behavior and supported GPU/HPC execution through GW-Compute; preserve Linux-only qualification.

Python-only implementation is not production completion.
