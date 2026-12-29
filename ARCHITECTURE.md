# GW-Compute - Architecture

## Responsibilities

Distributed scientific workload planning and execution on Linux using Rust.

Typed job and dataset manifests, resource-aware execution plans and independent local, Slurm and HTCondor adapters.

## Component boundary

Own distributed execution, resource requests, task states and data movement. Scientific libraries provide tasks and artifacts; the engine does not define physics.

The scientific or technical implementation owns its domain contracts and exposes tested interfaces. Data formats may vary by workload but shared schema versions, units, axes and provenance remain explicit. Native implementations use stable data interfaces and are independently validated. Release dependencies are versioned only when compatible artifacts exist; the initial integration contracts do not imply that dependencies have already been released.

## Dependencies

| Repository | Integration role |
| --- | --- |
| [GW-Rust](https://github.com/guillaumeboileaupro/GW-Rust) | Planned required integration dependency |

```mermaid
flowchart TD
  USER[User workflow] --> API[Public or local interface]
  API --> IMPL[GW-Compute implementation]
  IMPL --> OUT[GW-Compute results and diagnostics]
  IMPL --> DEP0[GW-Rust]

```

## Execution

Rust-first production on Linux; independent C++20 scientific and CUDA/ROCm backends where justified. Python is a reference, notebook/CLI interface or framework-specific adapter, not the sole production engine. PyO3 binds Rust and pybind11 binds C++; common versioned data contracts, parallel CPU and distributed Slurm/HTCondor task design are required from the start. No unconditional CUDA dependency or silent backend fallback.

Own Rust orchestration, bounded local CPU/GPU jobs, distributed task contracts and independent Slurm/HTCondor adapters. Keep native kernels and source data out of scheduler code.

## Versioning

- Independent semantic-versioned releases.
- Version constraints and schema compatibility tests before adding runtime dependencies.
- Native bindings are optional until their platform builds and numerical checks pass.
- No circular dependency between implementation packages.


## Shared physical constants

Consume [GW-Constants](https://github.com/guillaumeboileaupro/GW-Constants) at a pinned compatible catalog version when physical or detector reference values are needed. Do not introduce local duplicates. Keep explicit model parameters, actual orbits, and historical reproduction fixtures distinct from the universal catalog.
