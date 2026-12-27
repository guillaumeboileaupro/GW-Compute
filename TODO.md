# GW-Compute - Backlog

- [ ] **COMP-01 - Define distributed job contracts**: Specify immutable job IDs, resource requests, command arguments, input/output manifests and completion status.
- [ ] **COMP-02 - Implement local workload execution**: Establish bounded CPU and memory scheduling, checkpointing, cancellation and reproducible job manifests.
- [ ] **COMP-03 - Implement Slurm adapter**: Translate validated resource specifications into scheduler jobs; test submission, polling and cancellation with mocks and an authorized cluster.
- [ ] **COMP-04 - Implement HTCondor adapter**: Translate job and resource contracts, queue state and recovery; verify with mock and controlled cluster tests.
- [ ] **COMP-05 - Add GPU resource and data placement policies**: Schedule CUDA/ROCm jobs with explicit accelerator requirements, chunk placement and transfer accounting.
- [ ] **COMP-06 - Qualify distributed performance**: Benchmark scaling, worker memory, scheduler overhead, recovery, numerical equivalence and provenance.
