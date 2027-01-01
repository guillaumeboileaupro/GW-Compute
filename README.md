# GW-Compute

Distributed scientific workload planning and execution on Linux using Rust.

## Scope

Typed job and dataset manifests, resource-aware execution plans and independent local, Slurm and HTCondor adapters.

## Development status

The initial native library defines validated job resource requests. Scheduler execution adapters are development milestones.

## Technology

Rust-first production on Linux; independent C++20 scientific and CUDA/ROCm backends where justified. Python is a reference, notebook/CLI interface or framework-specific adapter, not the sole production engine. PyO3 binds Rust and pybind11 binds C++; common versioned data contracts, parallel CPU and distributed Slurm/HTCondor task design are required from the start. No unconditional CUDA dependency or silent backend fallback.

Own Rust orchestration, bounded local CPU/GPU jobs, distributed task contracts and independent Slurm/HTCondor adapters. Keep native kernels and source data out of scheduler code.

## Dependencies

| Repository | Integration role |
| --- | --- |
| [GW-Rust](https://github.com/guillaumeboileaupro/GW-Rust) | Planned required integration dependency |

## Development

```bash
cargo test --locked
```

- [Requirements](SPECIFICATIONS.md)
- [Architecture](ARCHITECTURE.md)
- [Development plan](DEV_PLAN.md)
- [Tasks](TODO.md)
- [Validation](docs/VALIDATION.md)
- [User workflows](docs/USER_EXPERIENCE.md)
- [Notebook interface](docs/NOTEBOOK_INTERFACE.md)

## Licence

GPL-3.0-only. See [LICENSE](LICENSE).
