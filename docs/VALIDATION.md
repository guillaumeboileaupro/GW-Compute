# Validation

The initial native library defines validated job resource requests. Scheduler execution adapters are development milestones.

| Qualification | Evidence |
| --- | --- |
| Contract tests | Valid and invalid inputs, units, dimensions and schema compatibility. |
| Numerical checks | Explicit reference equations or calculations, independent fixtures and tolerances. |
| Integration | Versioned dependencies and reproducible end-to-end examples. |
| Performance | Input size, CPU/GPU model, wall time, peak memory, precision and scaling. |
| Release | Linux installation, artifact integrity and documented limitations. |

## Domain-specific checks

- COMP-01: Specify immutable job IDs, resource requests, command arguments, input/output manifests and completion status.
- COMP-02: Establish bounded CPU and memory scheduling, checkpointing, cancellation and reproducible job manifests.
- COMP-03: Translate validated resource specifications into scheduler jobs; test submission, polling and cancellation with mocks and an authorized cluster.
- COMP-04: Translate job and resource contracts, queue state and recovery; verify with mock and controlled cluster tests.
- COMP-05: Schedule CUDA/ROCm jobs with explicit accelerator requirements, chunk placement and transfer accounting.
- COMP-06: Benchmark scaling, worker memory, scheduler overhead, recovery, numerical equivalence and provenance.

Scientific results and performance targets are not established by documentation or contract tests alone.
