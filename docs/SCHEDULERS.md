# Slurm and HTCondor adapters

GW-Compute exposes the Rust `Scheduler` interface through `Slurm` and
`HtCondor`. Their default `ProcessRunner` calls the scheduler programs
directly with separate command arguments. Tests inject a command runner
with recorded inputs and simulated outputs.

| Adapter | Submit | Poll | Eligible interruptions |
| --- | --- | --- | --- |
| Slurm | `sbatch --parsable`, with one batch task and no automatic requeue | Check `squeue` for the job first, then inspect the allocation record in `sacct` | Historical timeout, node or boot failure, preemption, with no live queue record |
| HTCondor | `condor_submit -terse`, one vanilla job on a shared filesystem | Check `condor_q`, then `condor_history` using selected JSON attributes | Historical completed attempt with `ExitBySignal` set and no queue record |

Queued, running, held and requeued attempts remain under scheduler
control. An explicit cancellation or non-retryable failure requires an
operator decision. A missing or ambiguous scheduler record also prevents
automatic submission. See the [Slurm CLI references](https://slurm.schedmd.com/sbatch.html)
and [HTCondor submit language](https://htcondor.readthedocs.io/en/latest/man-pages/htcondor-jdl.html).

## Submit and resume one run

1. Bind a checkpoint directory to the GW-Core manifest with
   `CheckpointStore::open`. Use a filesystem visible to the workers and
   the controller. Each worker should commit its own chunk through the
   checkpoint protocol.
2. Build a `JobSpec` with an absolute worker path, argument list and
   `JobResources`. Call `submit_new` with `Attempt::NotSubmitted`.
   Associate the returned job ID with the chunk stream ID. The adapter
   job IDs support display and parsing for external storage.
3. Retain the latest `Attempt` for every chunk. For a recovery pass,
   call `resume_interrupted` with that mutable list and a function that
   rebuilds each worker command from its original manifest chunk. The
   controller checks the checkpoint and scheduler again before submitting a replacement. Accepted replacement IDs update the list immediately.
4. Save the attempt map in the calling application. If a submission
   returns an unusable reply, the attempt becomes `SubmissionUnknown`.
   Other accepted IDs from the same pass are preserved. Reconcile the
   unknown attempt with the scheduler before authorizing a new one.

Memory requests round up to MiB. Slurm rounds wall time up to minutes.
HTCondor uses `allowed_execute_duration` in seconds, which may place an
overdue job on hold. The caller must handle held jobs explicitly.
HTCondor uses shared paths and disables file transfer. Its executable
path uses letters, digits, dot, underscore, slash and hyphen.
HTCondor arguments accept printable ASCII, including spaces and quotes,
and reject dollar macros. Slurm quotes executable and arguments for its
batch shell. Neither adapter inserts shell code supplied as an argument
into the batch script as executable shell syntax.

## Scope of qualification

The adapter tests compare exact command arguments and submission text,
simulate live and historical responses, and verify selective resubmission,
updated attempt IDs, rejection of malformed records and no automatic
retry after an ambiguous acknowledgement. A local `/bin/cat` test
verifies the subprocess stdin path. Run them with
`cargo test --locked --test scheduler_adapters`.

The implementation targets single-job submissions in a single Slurm
cluster or the default HTCondor schedd. The caller owns persistence and
single-controller coordination. Exactly-once submissions across
controller crashes, job arrays, federated Slurm IDs, transfer staging,
scheduler cancellation and verification on real clusters remain open.
