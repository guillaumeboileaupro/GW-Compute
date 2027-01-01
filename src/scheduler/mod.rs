// SPDX-License-Identifier: GPL-3.0-only
//! Command-based scheduler adapters and single-controller restart coordination.

mod htcondor;
mod slurm;

pub use htcondor::{HtCondor, HtCondorJobId};
pub use slurm::{Slurm, SlurmJobId};

use crate::checkpoint::{CheckpointStore, ChunkObservation, SchedulerState};
use crate::run_manifest::{ChunkManifest, RunManifest};
use crate::JobResources;
use std::collections::{BTreeMap, BTreeSet};
use std::io::{self, ErrorKind, Seek, Write};
use std::path::Path;
use std::process::{Command, Output, Stdio};

pub struct JobSpec {
    pub executable: String,
    pub arguments: Vec<String>,
    pub resources: JobResources,
}

impl JobSpec {
    fn validate(&self) -> io::Result<()> {
        if !Path::new(&self.executable).is_absolute()
            || std::iter::once(&self.executable)
                .chain(&self.arguments)
                .any(|value| value.chars().any(char::is_control))
        {
            return Err(io::Error::new(ErrorKind::InvalidInput,
                "scheduler job requires an absolute executable and arguments without control characters"));
        }
        Ok(())
    }

    fn memory_mib(&self) -> u64 {
        self.resources.memory_bytes.get().div_ceil(1024 * 1024)
    }
}

/// Injectable command boundary. The default runner invokes the CLI directly.
pub trait CommandRunner {
    fn run(&self, program: &str, args: &[&str], input: Option<&str>) -> io::Result<Output>;
}

pub struct ProcessRunner;

impl CommandRunner for ProcessRunner {
    fn run(&self, program: &str, args: &[&str], input: Option<&str>) -> io::Result<Output> {
        let stdin = match input {
            Some(input) => {
                let mut file = tempfile::tempfile()?;
                file.write_all(input.as_bytes())?;
                file.rewind()?;
                Stdio::from(file)
            }
            None => Stdio::null(),
        };
        Command::new(program)
            .args(args)
            .env("LC_ALL", "C")
            .stdin(stdin)
            .output()
    }
}

pub trait Scheduler {
    type JobId: Ord;

    fn submit(&self, job: &JobSpec) -> io::Result<Self::JobId>;
    fn poll(&self, id: &Self::JobId) -> io::Result<SchedulerState>;
}

#[derive(Debug, PartialEq, Eq)]
pub enum Attempt<Id> {
    NotSubmitted,
    Tracked(Id),
    /// Submission was attempted without obtaining a reliable job ID.
    /// Reconcile the queue before changing this state.
    SubmissionUnknown,
}

pub struct ScheduledChunk<Id> {
    pub stream_id: u64,
    pub attempt: Attempt<Id>,
}

pub fn submit_new<S: Scheduler>(
    scheduler: &S,
    attempt: &mut Attempt<S::JobId>,
    job: &JobSpec,
) -> io::Result<()> {
    if !matches!(attempt, Attempt::NotSubmitted) {
        return Err(io::Error::new(
            ErrorKind::InvalidInput,
            "chunk already has a submission attempt",
        ));
    }
    submit_attempt(scheduler, attempt, job)
}

/// Reconcile one run and submit replacement jobs for eligible chunks.
///
/// Mutates each attempt immediately after submitting. The caller must persist
/// the attempt map and reconcile ambiguous results before retrying.
pub fn resume_interrupted<S: Scheduler>(
    scheduler: &S,
    store: &CheckpointStore,
    manifest: &RunManifest,
    chunks: &mut [ScheduledChunk<S::JobId>],
    mut job_for: impl FnMut(&ChunkManifest) -> io::Result<JobSpec>,
) -> io::Result<Vec<u64>> {
    let mut ids = BTreeSet::new();
    let mut indices = BTreeMap::new();
    let mut observations = Vec::with_capacity(chunks.len());
    for (index, chunk) in chunks.iter().enumerate() {
        if indices.insert(chunk.stream_id, index).is_some() {
            return Err(io::Error::new(
                ErrorKind::InvalidInput,
                "duplicate scheduled stream ID",
            ));
        }
        let state = match &chunk.attempt {
            Attempt::NotSubmitted => SchedulerState::NotSubmitted,
            Attempt::Tracked(id) => {
                if !ids.insert(id) {
                    return Err(io::Error::new(
                        ErrorKind::InvalidInput,
                        "scheduler job assigned to multiple chunks",
                    ));
                }
                scheduler.poll(id)?
            }
            Attempt::SubmissionUnknown => {
                return Err(io::Error::other(
                    "reconcile unknown scheduler submission before resuming",
                ))
            }
        };
        observations.push(ChunkObservation {
            stream_id: chunk.stream_id,
            state,
        });
    }

    let mut submitted = Vec::new();
    for chunk in store.interrupted_chunks(manifest, &observations)? {
        let attempt = &mut chunks[indices[&chunk.stream_id]].attempt;
        if let Attempt::Tracked(previous_id) = attempt {
            if scheduler.poll(previous_id)? != SchedulerState::Interrupted
                || store.completed_artifact(chunk.stream_id)?.is_some()
            {
                continue;
            }
        }
        let job = job_for(&chunk)?;
        submit_attempt(scheduler, attempt, &job)?;
        submitted.push(chunk.stream_id);
    }
    Ok(submitted)
}

fn submit_attempt<S: Scheduler>(
    scheduler: &S,
    attempt: &mut Attempt<S::JobId>,
    job: &JobSpec,
) -> io::Result<()> {
    *attempt = Attempt::SubmissionUnknown;
    *attempt = Attempt::Tracked(scheduler.submit(job)?);
    Ok(())
}

fn checked_stdout(program: &str, output: Output) -> io::Result<String> {
    if !output.status.success() {
        return Err(io::Error::other(format!(
            "{program} exited with {}",
            output.status
        )));
    }
    String::from_utf8(output.stdout).map_err(invalid_response)
}

fn invalid_response(error: impl Into<Box<dyn std::error::Error + Send + Sync>>) -> io::Error {
    io::Error::new(ErrorKind::InvalidData, error)
}

fn numeric_id(value: &str) -> io::Result<u64> {
    if value.is_empty() || !value.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(invalid_response("invalid scheduler job ID"));
    }
    value.parse().map_err(invalid_response)
}

pub(crate) fn validate_submission_tag(tag: &str) -> io::Result<()> {
    let Some(uuid) = tag.strip_prefix("gwc-") else {
        return Err(io::Error::new(
            ErrorKind::InvalidInput,
            "invalid submission tag",
        ));
    };
    if uuid.len() == 36
        && uuid.bytes().enumerate().all(|(index, byte)| {
            if matches!(index, 8 | 13 | 18 | 23) {
                byte == b'-'
            } else {
                byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte)
            }
        })
    {
        Ok(())
    } else {
        Err(io::Error::new(
            ErrorKind::InvalidInput,
            "invalid submission tag",
        ))
    }
}

fn unique_submission<Id: Ord>(ids: impl IntoIterator<Item = Id>) -> io::Result<Option<Id>> {
    let mut ids: BTreeSet<_> = ids.into_iter().collect();
    if ids.len() > 1 {
        return Err(invalid_response(
            "multiple scheduler jobs match the submission tag",
        ));
    }
    Ok(ids.pop_first())
}
