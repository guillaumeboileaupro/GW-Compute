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
2. Open `controller::Controller` with that store, a scheduler adapter
   and a stable scope identifying the scheduler endpoint and account.
   Open it with the same scope after a restart. The journal
   `scheduler-attempts.json` binds to the canonical manifest, scheduler
   backend and scope and records the latest job ID and observed state
   for every stream. An exclusive file lock prevents a second controller
   from acting on the same checkpoint directory.
3. Build a `JobSpec` with an absolute worker path, argument list and
   `JobResources`. Call `Controller::submit_new` to submit an untracked
   block, and `Controller::poll` to update its last observed state.
   Call `Controller::resume_interrupted` to refresh existing jobs and
   replace only confirmed interrupted attempts without committed output.
4. The controller persists `SubmissionUnknown` with a unique correlation
   tag before invoking the scheduler. Slurm carries it as the job name.
   HTCondor carries it as the `GWComputeSubmission` job attribute. When
   the controller polls or resumes after a restart, it searches the
   queue and accounting history for that exact tag. One matching job ID
   is adopted and persisted, including when it appears in both views.
   Missing, conflicting or unreadable records keep the submission
   unknown and prevent automatic resubmission. Use
   `reconcile_submission` for pre-existing journal entries without a
   tag, or for an operator-confirmed outcome when records remain
   unavailable. Pass `None` only after confirming that no job was
   created.

The controller owns both its journal and lock file. Preserve them with
the checkpoint data. It refuses to recreate an initialized journal
that has disappeared. The lower-level scheduler and in-memory helpers
remain available to callers that handle their own persistence.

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

The implementation targets Linux with Rust 1.89 or later and single-job
submissions in one Slurm cluster or default HTCondor schedd. The controller
tests use a local filesystem. Recovery depends on the scheduler preserving
job names or ClassAd attributes in its active queue and accounting history.
An empty lookup can mean delayed or expired history, so it never authorizes
a new submission. Real cluster behavior and locking semantics on network
filesystems need separate validation. Job arrays, federated Slurm IDs,
staging and scheduler cancellation remain open.
