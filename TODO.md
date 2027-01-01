# GW-Compute - Backlog

- [ ] **COMP-01 - Define distributed job contracts**: Specify immutable job IDs, resource requests, command arguments, input/output manifests and completion status.
- [ ] **COMP-02 - Implement local workload execution**: Establish bounded CPU and memory scheduling, checkpointing, cancellation and reproducible job manifests.
- [ ] **COMP-03 - Implement Slurm adapter**: Translate validated resource specifications into scheduler jobs; test submission, polling and cancellation with mocks and an authorized cluster.
- [ ] **COMP-04 - Implement HTCondor adapter**: Translate job and resource contracts, queue state and recovery; verify with mock and controlled cluster tests.
- [ ] **COMP-05 - Add GPU resource and data placement policies**: Schedule CUDA/ROCm jobs with explicit accelerator requirements, chunk placement and transfer accounting.
- [ ] **COMP-06 - Qualify distributed performance**: Benchmark scaling, worker memory, scheduler overhead, recovery, numerical equivalence and provenance.

## Implementation checkpoints

Complete these checkpoints within their parent tasks; keep the parent open until its acceptance checks are satisfied.

- [ ] **COMP-01.1 - Define job and artifact identity**: Validate declared inputs, output schema versions, partition IDs and resource constraints. Test deterministic identity and incompatible inputs.
- [ ] **COMP-02.1 - Design a bounded-memory local executor**: Implement resource-aware scheduling, atomic result commit, cancellation and restart with failed/partial task fixtures.
- [ ] **COMP-03.1 - Develop Slurm execution contract**: Test submission and state mapping with a local mock, dependency failures, preemption, logs and resumable output.
- [ ] **COMP-04.1 - Develop HTCondor execution contract**: Test queue/state mapping, resource specification, retries, transfer manifest and interrupted job recovery.
- **COMP-03.1 / COMP-04.1 (partial)**: Simulate distributed resume for Slurm and HTCondor on the same GW-Core manifest. Verify only terminal interrupted chunks without committed output are relaunched, and reject incomplete/ambiguous scheduler snapshots. See [simulator evidence](docs/VALIDATION.md#scheduler-resume-with-local-simulators). Production scheduler adapters and cluster qualification remain open.
- **COMP-03.1 / COMP-04.1 (partial)**: Implement single-job Slurm and HTCondor CLI submission, queue/history polling and selective resume against the local checkpoint store. Validate command and recovery behavior with six command-boundary tests. Cancellation, transfer handling and verification on real clusters remain open. See [adapter contract](docs/SCHEDULERS.md).
- **COMP-02.1 / COMP-03.1 / COMP-04.1 (partial)**: Persist scheduler IDs, observed states and unknown submissions in a manifest-bound journal. Five local restart tests cover Slurm, HTCondor, automatic tag-based reconciliation after controller exit, delayed or conflicting lookups, and missing or incompatible journal state. See [controller recovery](docs/VALIDATION.md#durable-controller-recovery).
- [ ] **COMP-05.1 - Develop data placement and device limits**: Test partition placement, host/device memory budgets, no-GPU fallback, duplicate task prevention and transfer accounting.

## Observation and spectral qualification checkpoints

- [ ] Add a preflight test for short local simulation jobs that records sample count, channel count, dtype, expected bytes, intermediate workspace and model/checksum provenance. Reject over-budget work before allocating output or submitting to a scheduler.
- [ ] Validate reproducibility across chunk boundaries, worker ordering and retries; reserve larger Slurm/HTCondor stages for explicitly configured workloads.

## Next integrated scientific milestones (2026-12-29)

- [ ] **COMP-01.2**: Extend the immutable task manifest for orbit/geometry/source SHA-256, estimator metadata, frequency/sky/time ranges and RNG stream IDs. Test duplicate/missing partitions, overlap at retarded-delay boundaries and reproducibility on retry.
- **COMP-01.2 / COMP-02.1 (partial)**: Integrate GW-Core v1 JSON on a single logical axis and resume one local block by canonical manifest and stream ID. Cross-language fixture, partition rejection, failed-write replay and concurrent no-clobber tests are in `tests/gw_core_resume.rs`. Multi-axis/retarded-delay support, scheduler integration and resource enforcement remain open. See [validation](docs/VALIDATION.md#gw-core-v1-manifest-and-local-chunk-resume).
- [ ] **COMP-02.2 / COMP-06.1**: Run the bounded CReMA moving-response and ET correlated-covariance experiments as representative task fixtures with explicit disk/RSS limits. Partition future sky integration by coordinates, then verify deterministic weighted reduction and valid-support handling before using cluster backends.

## Native-first architecture correction

- [ ] **Native production gate**: Own Rust orchestration, bounded local CPU/GPU jobs, distributed task contracts and independent Slurm/HTCondor adapters. Keep native kernels and source data out of scheduler code. Record owned native API, shared data schema, independent scientific parity, Linux build, parallel CPU and bounded-memory measurements. Qualify CUDA/ROCm and distributed execution by workload; do not close this gate on documentation or Python-only tests.
- [ ] **Constants and configuration gate**: Audit all physical literals and consume versioned GW-Constants where applicable; retain explicit configuration, reference fixtures and historical parameter sets; test unit and binary64 parity.
