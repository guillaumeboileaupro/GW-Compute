# GW-Compute

Distributed scientific workload planning and execution on Linux using Rust.

## Scope

Typed job and dataset manifests, resource-aware execution plans and independent local, Slurm and HTCondor adapters.

## Development status

The initial native library defines validated job resource requests. Scheduler execution adapters are development milestones.

## Technology

Rust; Python bindings via PyO3. Linux is the target platform. Software releases are distributed through GitHub Releases and applicable Python and Conda package channels.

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

## Licence

GPL-3.0-only. See [LICENSE](LICENSE).
