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

## GW-Core v1 manifest and local chunk resume

`RunManifest::from_json` consumes the GW-Core JSON contract independently
in Rust. The fixture `tests/fixtures/gw-core-run-v1.json` was emitted by
[GW-Core commit a1e5ec6](https://github.com/guillaumeboileaupro/GW-Core/commit/a1e5ec6564d4d3903f126677bc8381dd0a6e5ac8).
The test compares exact canonical bytes and accepts reordered partitions
when they cover the same axis. Ranges, RNG identity, precision and input
and configuration checksums are validated as metadata. Input files are
verified by their respective callers.

`CheckpointStore::open` binds a local directory to the canonical run
manifest. `run_chunk` passes the original range and RNG metadata to a
callback that writes one artifact incrementally. A successful write is
synced and committed with a no-clobber operation. An error leaves no
completed result. Reopening the directory with the same manifest skips
completed blocks and preserves the seed and stream ID for a retry.
Concurrent attempts may both compute, but only one can commit the final
artifact. A directory containing detached block outputs without a run
manifest is rejected.

```bash
cargo test --locked
```

The Linux integration tests reject missing, duplicate and overlapping
partitions, duplicate RNG stream IDs and invalid schema fields. They
test an interrupted write and reopen, compare replayed bytes against a
fresh execution, and test competing writers and mismatched manifests.
The tests use synthetic outputs and a local filesystem. Slurm,
HTCondor, output checksum verification, crash recovery on network
filesystems and the full resource-aware executor remain separate work.
