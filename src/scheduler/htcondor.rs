// SPDX-License-Identifier: GPL-3.0-only
use super::{
    checked_stdout, invalid_response, numeric_id, CommandRunner, JobSpec, ProcessRunner, Scheduler,
};
use super::{unique_submission, validate_submission_tag};
use crate::checkpoint::SchedulerState;
use crate::controller::PersistentScheduler;
use serde::Deserialize;
use std::fmt;
use std::io::{self, ErrorKind};
use std::str::FromStr;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct HtCondorJobId {
    cluster: u64,
    process: u64,
}

impl FromStr for HtCondorJobId {
    type Err = io::Error;

    fn from_str(value: &str) -> io::Result<Self> {
        let (cluster, process) = value
            .split_once('.')
            .ok_or_else(|| invalid_response("invalid HTCondor job ID"))?;
        let cluster = numeric_id(cluster)?;
        if cluster == 0 {
            return Err(invalid_response("invalid HTCondor cluster ID"));
        }
        Ok(Self {
            cluster,
            process: numeric_id(process)?,
        })
    }
}

impl fmt::Display for HtCondorJobId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{}.{}", self.cluster, self.process)
    }
}

pub struct HtCondor<R = ProcessRunner>(pub R);

impl Default for HtCondor {
    fn default() -> Self {
        Self(ProcessRunner)
    }
}

impl<R: CommandRunner> Scheduler for HtCondor<R> {
    type JobId = HtCondorJobId;

    fn submit(&self, job: &JobSpec) -> io::Result<Self::JobId> {
        self.submit_job(job, None)
    }

    fn poll(&self, id: &Self::JobId) -> io::Result<SchedulerState> {
        let id_text = id.to_string();
        let args = [
            &id_text,
            "-json",
            "-attributes",
            "ClusterId,ProcId,JobStatus,ExitBySignal,ExitCode",
        ];
        let live = read_ad(self.0.run("condor_q", &args, None)?, "condor_q", id)?;
        if live.is_some() {
            return Ok(SchedulerState::Active);
        }
        let history = read_ad(
            self.0.run("condor_history", &args, None)?,
            "condor_history",
            id,
        )?
        .ok_or_else(|| invalid_response("HTCondor job missing from queue and history"))?;
        match (history.status, history.exit_by_signal, history.exit_code) {
            (4, Some(true), _) => Ok(SchedulerState::Interrupted),
            (4, Some(false), Some(0)) => Ok(SchedulerState::Completed),
            (4, Some(false), Some(_)) | (3, _, _) => Ok(SchedulerState::Blocked),
            (1 | 2 | 5 | 6 | 7, _, _) => Ok(SchedulerState::Active),
            _ => Err(invalid_response(
                "HTCondor job has no unambiguous supported history state",
            )),
        }
    }
}

impl<R: CommandRunner> HtCondor<R> {
    fn submit_job(&self, job: &JobSpec, tag: Option<&str>) -> io::Result<HtCondorJobId> {
        let description = submit_description(job, tag)?;
        let args = ["-terse", "-single-cluster", "-maxjobs", "1", "-"];
        let reply = checked_stdout(
            "condor_submit",
            self.0.run("condor_submit", &args, Some(&description))?,
        )?;
        let pieces: Vec<_> = reply.split_whitespace().collect();
        match pieces.as_slice() {
            [id] => id.parse(),
            [first, "-", last] if first == last => first.parse(),
            _ => Err(invalid_response("expected one HTCondor job ID")),
        }
    }
}

impl<R: CommandRunner> PersistentScheduler for HtCondor<R> {
    const BACKEND: &'static str = "htcondor";

    fn submit_tagged(&self, job: &JobSpec, tag: &str) -> io::Result<Self::JobId> {
        validate_submission_tag(tag)?;
        self.submit_job(job, Some(tag))
    }

    fn find_submission(&self, tag: &str) -> io::Result<Option<Self::JobId>> {
        validate_submission_tag(tag)?;
        let constraint = format!("GWComputeSubmission == \"{tag}\"");
        let args = [
            "-constraint",
            &constraint,
            "-json",
            "-attributes",
            "ClusterId,ProcId,GWComputeSubmission",
        ];
        let mut ids = Vec::new();
        for program in ["condor_q", "condor_history"] {
            let stdout = checked_stdout(program, self.0.run(program, &args, None)?)?;
            let records: Vec<SubmissionAd> =
                serde_json::from_str(&stdout).map_err(invalid_response)?;
            for record in records {
                if record.tag != tag || record.cluster == 0 {
                    return Err(invalid_response(
                        "invalid or mismatched HTCondor submission record",
                    ));
                }
                ids.push(HtCondorJobId {
                    cluster: record.cluster,
                    process: record.process,
                });
            }
        }
        unique_submission(ids)
    }
}

#[derive(Deserialize)]
struct SubmissionAd {
    #[serde(rename = "ClusterId")]
    cluster: u64,
    #[serde(rename = "ProcId")]
    process: u64,
    #[serde(rename = "GWComputeSubmission")]
    tag: String,
}

fn submit_description(job: &JobSpec, tag: Option<&str>) -> io::Result<String> {
    job.validate()?;
    // The submit language expands dollar macros even inside quoted strings.
    if !job
        .executable
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || b"/._-".contains(&b))
        || job
            .arguments
            .iter()
            .any(|arg| !arg.is_ascii() || arg.contains('$'))
    {
        return Err(io::Error::new(
            ErrorKind::InvalidInput,
            "unsupported HTCondor executable path or argument characters",
        ));
    }
    let argv = job
        .arguments
        .iter()
        .map(|arg| format!("'{}'", arg.replace('\'', "''").replace('"', "\"\"")))
        .collect::<Vec<_>>()
        .join(" ");
    let tag_field = tag
        .map(|value| format!("+GWComputeSubmission = \"{value}\"\n"))
        .unwrap_or_default();
    Ok(format!(
        concat!(
            "universe = vanilla\nexecutable = {}\narguments = \"{}\"\n",
            "should_transfer_files = NO\ntransfer_executable = False\n",
            "request_cpus = {}\nrequest_memory = {}MB\nrequest_gpus = {}\n",
            "allowed_execute_duration = {}\nmax_retries = 0\n{}queue 1\n",
        ),
        job.executable,
        argv,
        job.resources.cpu_cores,
        job.memory_mib(),
        job.resources.accelerator_count,
        job.resources.walltime_seconds,
        tag_field,
    ))
}

#[derive(Deserialize)]
struct JobAd {
    #[serde(rename = "ClusterId")]
    cluster: u64,
    #[serde(rename = "ProcId")]
    process: u64,
    #[serde(rename = "JobStatus")]
    status: u8,
    #[serde(rename = "ExitBySignal")]
    exit_by_signal: Option<bool>,
    #[serde(rename = "ExitCode")]
    exit_code: Option<i64>,
}

fn read_ad(
    output: std::process::Output,
    program: &str,
    id: &HtCondorJobId,
) -> io::Result<Option<JobAd>> {
    let output = checked_stdout(program, output)?;
    let records: Vec<JobAd> = serde_json::from_str(&output).map_err(invalid_response)?;
    let mut records = records.into_iter();
    let Some(record) = records.next() else {
        return Ok(None);
    };
    if record.cluster != id.cluster || record.process != id.process || records.next().is_some() {
        return Err(invalid_response(
            "ambiguous or mismatched HTCondor job record",
        ));
    }
    Ok(Some(record))
}
