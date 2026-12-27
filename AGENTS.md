# GW-Compute - Development guide

## Scope

Distributed scientific workload planning and execution on Linux using Rust.

## Ownership and interface boundaries

Own distributed execution, resource requests, task states and data movement. Scientific libraries provide tasks and artifacts; the engine does not define physics.

## Working on this repository

- Keep domain responsibilities and interface contracts explicit.
- Maintain documented units, parameter conventions, error handling and validation fixtures.
- Add tests for changed behavior and boundary conditions.
- For numerical changes, record reference comparisons and tolerances.
- For optimization changes, compare elapsed time, peak memory and numerical agreement.
- Keep dependency releases and contracts compatible with their documented versions.

## Development sequence

1. Select a task and checkpoint in [TODO.md](TODO.md); read its acceptance criteria in [DEV_PLAN.md](DEV_PLAN.md).
2. Define input/output contracts, units, supported domain, failure states and the smallest independent fixture before implementing behavior.
3. Keep optional backends independently installable. Compare scientifically meaningful outputs using an independently justified tolerance; record runtime and peak memory for performance changes.
4. Extend tests for normal, boundary and invalid cases. Distinguish contract fixtures from physical reference results. Update the matching task only when evidence exists.

## Domain priorities

- COMP-01.1: Define job and artifact identity.
- COMP-02.1: Design a bounded-memory local executor.
- COMP-03.1: Develop Slurm execution contract.
- COMP-04.1: Develop HTCondor execution contract.
- COMP-05.1: Develop data placement and device limits.

## Checks

```bash
cargo test --locked
```

See [requirements](SPECIFICATIONS.md), [architecture](ARCHITECTURE.md) and [validation](docs/VALIDATION.md).
