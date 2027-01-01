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

## Scheduler resume with local simulators

`CheckpointStore::interrupted_chunks` builds a retry plan from a
complete snapshot for the same canonical GW-Core run. It requires one
current observation per declared stream. An incomplete, duplicate,
foreign or inconsistent snapshot fails before any plan is returned.
A scheduler-completed block without a committed artifact is an error.

A confirmed terminal interruption with no artifact is eligible for
retry. Queued, running, suspended, held and never-submitted blocks stay
out of the retry plan. An existing committed artifact takes precedence
over a later interrupted status. The plan preserves original chunk
ranges and stream IDs in manifest order.

The tests simulate Slurm timeout and node failure and HTCondor terminal,
signal-exited attempts from job history. Slurm-requeued and HTCondor-idle
attempts remain under scheduler control. The HTCondor model treats a
signal exit as terminal only after history confirms that the job is no
longer queued and will not be automatically retried. See the [Slurm job
states](https://slurm.schedmd.com/job_state_codes.html) and the [HTCondor
job ClassAd attributes](https://htcondor.readthedocs.io/en/latest/classad-attributes/job-classad-attributes.html).

Each simulator starts with eight blocks and records submissions.
Exactly streams 8 and 12 are relaunched. The two committed outputs
are preserved, including one whose scheduler attempt is marked
interrupted. A second planning pass after submission finds nothing to
retry. The resumed bytes match a fresh run on both streams.

```bash
cargo test --locked --test scheduler_resume
```

These in-process simulations use the local checkpoint store. Production
scheduler submission, polling and reconciliation across controllers
remain separate work. In production, the caller must refresh scheduler
state and deduplicate submissions if another controller can act between
planning and submission. Network filesystem and scheduler-managed
transfer behavior were outside the simulation.

## Scheduler command adapters

The [Slurm and HTCondor adapters](SCHEDULERS.md) are exercised with an
injected command runner. The tests verify resource and argument encoding,
queue-to-history fallback, preservation of a completed artifact,
replacement of only the interrupted job, no resubmission after a live
requeue and rejection of missing, malformed or ambiguous scheduler
records. One local subprocess test verifies that stdin reaches the
program unchanged. Run `cargo test --locked --test scheduler_adapters`.
These tests require neither scheduler installation nor a real cluster.

## Durable controller recovery

Run `cargo test --locked --test controller_restart` on Linux. Five tests
use simulated scheduler commands and a real local journal. Each backend
reopens persisted IDs and states, replaces just the interrupted block,
and reopens again without submitting a duplicate. The completed
artifact is unchanged. The tests also exercise writer exclusion and
scope and backend binding.

Separate subprocesses stop after Slurm and HTCondor mocks accept a
replacement and before the ID reaches the controller. After reopening,
an initially missing lookup and a conflicting lookup both generate zero
new submissions. Slurm recovery adopts the same ID reported by the queue
and history. HTCondor recovery adopts a historical job with a committed
artifact. A further restart reuses the saved IDs without resubmitting.
Legacy unknown attempts without tags still require explicit
reconciliation. A missing initialized journal fails closed. These tests
require neither scheduler installation nor a networked cluster.
