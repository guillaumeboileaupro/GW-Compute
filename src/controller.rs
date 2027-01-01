// SPDX-License-Identifier: GPL-3.0-only
//! Durable, single-controller scheduler state for one checkpoint directory.

use crate::checkpoint::{CheckpointStore, ChunkObservation, SchedulerState};
use crate::run_manifest::{ChunkManifest, RunManifest};
use crate::scheduler::{validate_submission_tag, JobSpec, Scheduler};
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;
use std::fmt::Display;
use std::fs::{self, File, OpenOptions};
use std::io::{self, ErrorKind, Write};
use std::path::{Path, PathBuf};
use std::str::FromStr;
use tempfile::NamedTempFile;

const LEDGER: &str = "scheduler-attempts.json";
const LOCK: &str = "scheduler-controller.lock";

pub trait PersistentScheduler: Scheduler {
    const BACKEND: &'static str;

    fn submit_tagged(&self, job: &JobSpec, tag: &str) -> io::Result<Self::JobId>;
    fn find_submission(&self, tag: &str) -> io::Result<Option<Self::JobId>>;
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum JobAttempt {
    NotSubmitted,
    Tracked {
        job_id: String,
        last_state: Option<SchedulerState>,
    },
    SubmissionUnknown {
        previous_job_id: Option<String>,
    },
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct JobRecord {
    stream_id: u64,
    attempt: JobAttempt,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    submission_tag: Option<String>,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Ledger {
    schema_version: u32,
    backend: String,
    scope: String,
    manifest_json: String,
    jobs: Vec<JobRecord>,
}

/// An exclusive controller for one scheduler and GW-Core run.
pub struct Controller<'a, S: PersistentScheduler> {
    store: &'a CheckpointStore,
    manifest: &'a RunManifest,
    scheduler: &'a S,
    path: PathBuf,
    ledger: Ledger,
    _lock: File,
    poisoned: bool,
}

impl<'a, S> Controller<'a, S>
where
    S: PersistentScheduler,
    S::JobId: Display + FromStr<Err = io::Error>,
{
    /// Open using a stable scope that identifies the scheduler endpoint and account.
    pub fn open(store: &'a CheckpointStore, scheduler: &'a S, scope: &str) -> io::Result<Self> {
        if scope.is_empty() || scope.trim() != scope || scope.chars().any(char::is_control) {
            return Err(io::Error::new(
                ErrorKind::InvalidInput,
                "invalid scheduler scope",
            ));
        }

        let (root, manifest) = store.context();
        let mut lock = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(root.join(LOCK))?;
        lock.try_lock().map_err(|error| match error {
            std::fs::TryLockError::WouldBlock => io::Error::new(
                ErrorKind::WouldBlock,
                "scheduler controller is already open",
            ),
            std::fs::TryLockError::Error(error) => error,
        })?;
        let path = root.join(LEDGER);
        let canonical = manifest.to_json().map_err(io::Error::other)?;
        let mut streams: Vec<_> = manifest
            .chunks()
            .iter()
            .map(|chunk| chunk.stream_id)
            .collect();
        streams.sort_unstable();
        let initialized = lock.metadata()?.len() > 0;
        let ledger = match fs::read(&path) {
            Ok(raw) => serde_json::from_slice::<Ledger>(&raw).map_err(invalid_ledger)?,
            Err(error) if error.kind() == ErrorKind::NotFound && !initialized => {
                let ledger = Ledger {
                    schema_version: 1,
                    backend: S::BACKEND.into(),
                    scope: scope.into(),
                    manifest_json: canonical.clone(),
                    jobs: streams
                        .iter()
                        .map(|&stream_id| JobRecord {
                            stream_id,
                            attempt: JobAttempt::NotSubmitted,
                            submission_tag: None,
                        })
                        .collect(),
                };
                persist_ledger(&path, &ledger)?;
                ledger
            }
            Err(error) => return Err(error),
        };
        if ledger.schema_version != 1
            || ledger.backend != S::BACKEND
            || ledger.scope != scope
            || ledger.manifest_json != canonical
            || !ledger.jobs.iter().map(|job| job.stream_id).eq(streams)
        {
            return Err(invalid_ledger(
                "scheduler ledger does not match the run, backend or scope",
            ));
        }
        let mut job_ids = BTreeSet::new();
        let mut tags = BTreeSet::new();
        for record in &ledger.jobs {
            if let Some(tag) = &record.submission_tag {
                validate_submission_tag(tag).map_err(invalid_ledger)?;
                if record.attempt == JobAttempt::NotSubmitted || !tags.insert(tag) {
                    return Err(invalid_ledger(
                        "invalid or duplicate scheduler submission tag",
                    ));
                }
            }
            if let Some(value) = stored_id(&record.attempt) {
                let parsed = value.parse::<S::JobId>()?;
                if parsed.to_string() != value || !job_ids.insert(parsed) {
                    return Err(invalid_ledger("noncanonical or duplicate scheduler job ID"));
                }
            }
        }
        if !initialized {
            lock.write_all(b"initialized\n")?;
            lock.sync_all()?;
            File::open(root)?.sync_all()?;
        }
        Ok(Self {
            store,
            manifest,
            scheduler,
            path,
            ledger,
            _lock: lock,
            poisoned: false,
        })
    }

    pub fn attempt(&self, stream_id: u64) -> io::Result<&JobAttempt> {
        Ok(&self.ledger.jobs[self.index(stream_id)?].attempt)
    }

    pub fn submit_new(&mut self, stream_id: u64, job: &JobSpec) -> io::Result<()> {
        self.check_writable()?;
        let index = self.index(stream_id)?;
        if self.ledger.jobs[index].attempt != JobAttempt::NotSubmitted
            || self.store.completed_artifact(stream_id)?.is_some()
        {
            return Err(io::Error::new(
                ErrorKind::AlreadyExists,
                "chunk already submitted or completed",
            ));
        }
        self.submit(index, job)
    }

    pub fn poll(&mut self, stream_id: u64) -> io::Result<SchedulerState> {
        self.check_writable()?;
        let index = self.index(stream_id)?;
        self.recover_submission(index)?;
        let (observation, update) = self.observe(index)?;
        if let Some(attempt) = update {
            self.ledger.jobs[index].attempt = attempt;
            self.persist()?;
        }
        Ok(observation.state)
    }

    /// Refresh all job states and replace only eligible interrupted jobs.
    pub fn resume_interrupted(
        &mut self,
        mut job_for: impl FnMut(&ChunkManifest) -> io::Result<JobSpec>,
    ) -> io::Result<Vec<u64>> {
        self.check_writable()?;
        for index in 0..self.ledger.jobs.len() {
            self.recover_submission(index)?;
        }
        let updates = (0..self.ledger.jobs.len())
            .map(|index| self.observe(index))
            .collect::<io::Result<Vec<_>>>()?;
        let mut observations = Vec::with_capacity(updates.len());
        let mut changed = false;
        for (index, (observation, update)) in updates.into_iter().enumerate() {
            observations.push(observation);
            if let Some(attempt) = update {
                self.ledger.jobs[index].attempt = attempt;
                changed = true;
            }
        }
        if changed {
            self.persist()?;
        }

        let mut submitted = Vec::new();
        for chunk in self
            .store
            .interrupted_chunks(self.manifest, &observations)?
        {
            if self.poll(chunk.stream_id)? != SchedulerState::Interrupted
                || self.store.completed_artifact(chunk.stream_id)?.is_some()
            {
                continue;
            }
            let job = job_for(&chunk)?;
            self.submit(self.index(chunk.stream_id)?, &job)?;
            submitted.push(chunk.stream_id);
        }
        Ok(submitted)
    }

    /// Record the outcome of an explicit scheduler reconciliation.
    ///
    /// Pass an ID only after identifying the newly submitted job. Pass None
    /// only after confirming that the ambiguous submission did not create one.
    pub fn reconcile_submission(
        &mut self,
        stream_id: u64,
        job_id: Option<S::JobId>,
    ) -> io::Result<()> {
        self.check_writable()?;
        let index = self.index(stream_id)?;
        let JobAttempt::SubmissionUnknown { previous_job_id } = &self.ledger.jobs[index].attempt
        else {
            return Err(io::Error::new(
                ErrorKind::InvalidInput,
                "chunk has no unknown submission",
            ));
        };
        let attempt = match job_id {
            Some(id) => self.new_tracked(index, id)?,
            None => match previous_job_id {
                Some(id) => JobAttempt::Tracked {
                    job_id: id.clone(),
                    last_state: None,
                },
                None => JobAttempt::NotSubmitted,
            },
        };
        self.ledger.jobs[index].submission_tag = None;
        self.ledger.jobs[index].attempt = attempt;
        self.persist()
    }

    fn recover_submission(&mut self, index: usize) -> io::Result<()> {
        let record = &self.ledger.jobs[index];
        if !matches!(record.attempt, JobAttempt::SubmissionUnknown { .. }) {
            return Ok(());
        }
        let tag = record.submission_tag.as_deref().ok_or_else(|| {
            io::Error::other("legacy unknown submission has no tag; reconcile it explicitly")
        })?;
        let id = self.scheduler.find_submission(tag)?.ok_or_else(|| {
            io::Error::new(
                ErrorKind::WouldBlock,
                "submission is not yet visible; automatic retry remains blocked",
            )
        })?;
        self.ledger.jobs[index].attempt = self.new_tracked(index, id)?;
        self.persist()
    }

    fn observe(&self, index: usize) -> io::Result<(ChunkObservation, Option<JobAttempt>)> {
        let record = &self.ledger.jobs[index];
        let (state, update) = match &record.attempt {
            JobAttempt::NotSubmitted => (SchedulerState::NotSubmitted, None),
            JobAttempt::Tracked { job_id, last_state } => {
                let state = self.scheduler.poll(&job_id.parse()?)?;
                let update = (*last_state != Some(state)).then(|| JobAttempt::Tracked {
                    job_id: job_id.clone(),
                    last_state: Some(state),
                });
                (state, update)
            }
            JobAttempt::SubmissionUnknown { .. } => {
                return Err(io::Error::other(
                    "reconcile unknown scheduler submission before resuming",
                ))
            }
        };
        Ok((
            ChunkObservation {
                stream_id: record.stream_id,
                state,
            },
            update,
        ))
    }

    fn submit(&mut self, index: usize, job: &JobSpec) -> io::Result<()> {
        let previous_job_id = stored_id(&self.ledger.jobs[index].attempt).map(str::to_owned);
        let uuid = fs::read_to_string("/proc/sys/kernel/random/uuid")?;
        let tag = format!("gwc-{}", uuid.trim());
        validate_submission_tag(&tag)?;
        self.ledger.jobs[index].attempt = JobAttempt::SubmissionUnknown { previous_job_id };
        self.ledger.jobs[index].submission_tag = Some(tag.clone());
        self.persist()?;
        let id = self.scheduler.submit_tagged(job, &tag)?;
        self.ledger.jobs[index].attempt = self.new_tracked(index, id)?;
        self.persist()
    }

    fn new_tracked(&self, index: usize, id: S::JobId) -> io::Result<JobAttempt> {
        let job_id = id.to_string();
        if self
            .ledger
            .jobs
            .iter()
            .any(|record| stored_id(&record.attempt) == Some(&job_id))
        {
            return Err(invalid_ledger(format!(
                "scheduler returned a job ID already recorded for stream {}",
                self.ledger.jobs[index].stream_id
            )));
        }
        Ok(JobAttempt::Tracked {
            job_id,
            last_state: None,
        })
    }

    fn index(&self, stream_id: u64) -> io::Result<usize> {
        self.ledger
            .jobs
            .binary_search_by_key(&stream_id, |record| record.stream_id)
            .map_err(|_| io::Error::new(ErrorKind::InvalidInput, "unknown chunk stream ID"))
    }

    fn check_writable(&self) -> io::Result<()> {
        if self.poisoned {
            return Err(io::Error::other(
                "scheduler ledger write failed; close and reopen the controller",
            ));
        }
        Ok(())
    }

    fn persist(&mut self) -> io::Result<()> {
        let result = persist_ledger(&self.path, &self.ledger);
        if result.is_err() {
            self.poisoned = true;
        }
        result
    }
}

fn stored_id(attempt: &JobAttempt) -> Option<&str> {
    match attempt {
        JobAttempt::NotSubmitted => None,
        JobAttempt::Tracked { job_id, .. } => Some(job_id),
        JobAttempt::SubmissionUnknown { previous_job_id } => previous_job_id.as_deref(),
    }
}

fn persist_ledger(path: &Path, ledger: &Ledger) -> io::Result<()> {
    let root = path
        .parent()
        .expect("ledger path has a controller directory");
    let mut pending = NamedTempFile::new_in(root)?;
    serde_json::to_writer(&mut pending, ledger).map_err(io::Error::other)?;
    pending.as_file().sync_all()?;
    pending.persist(path).map_err(|error| error.error)?;
    File::open(root)?.sync_all()
}

fn invalid_ledger(error: impl Into<Box<dyn std::error::Error + Send + Sync>>) -> io::Error {
    io::Error::new(ErrorKind::InvalidData, error)
}
