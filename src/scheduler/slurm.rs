// SPDX-License-Identifier: GPL-3.0-only
use super::{
    checked_stdout, invalid_response, numeric_id, CommandRunner, JobSpec, ProcessRunner, Scheduler,
};
use super::{unique_submission, validate_submission_tag};
use crate::checkpoint::SchedulerState;
use crate::controller::PersistentScheduler;
use std::fmt;
use std::io;
use std::str::FromStr;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct SlurmJobId(u64);

impl FromStr for SlurmJobId {
    type Err = io::Error;

    fn from_str(value: &str) -> io::Result<Self> {
        let id = numeric_id(value)?;
        if id == 0 {
            return Err(invalid_response("invalid Slurm job ID"));
        }
        Ok(Self(id))
    }
}

impl fmt::Display for SlurmJobId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(formatter)
    }
}

pub struct Slurm<R = ProcessRunner>(pub R);

impl Default for Slurm {
    fn default() -> Self {
        Self(ProcessRunner)
    }
}

impl<R: CommandRunner> Scheduler for Slurm<R> {
    type JobId = SlurmJobId;

    fn submit(&self, job: &JobSpec) -> io::Result<Self::JobId> {
        self.submit_job(job, None)
    }

    fn poll(&self, id: &Self::JobId) -> io::Result<SchedulerState> {
        let job = format!("--jobs={id}");
        let live = self.0.run(
            "squeue",
            &["--local", "--noheader", &job, "--format=%i|%T"],
            None,
        )?;
        let not_in_queue = !live.status.success()
            && live.stdout.iter().all(u8::is_ascii_whitespace)
            && String::from_utf8_lossy(&live.stderr).trim()
                == "slurm_load_jobs error: Invalid job id specified";
        if !not_in_queue && state_for(&checked_stdout("squeue", live)?, id)?.is_some() {
            return Ok(SchedulerState::Active);
        }

        let args = [
            "--noheader",
            "--parsable2",
            "--allocations",
            &job,
            "--format=JobIDRaw,State%32",
        ];
        let history = checked_stdout("sacct", self.0.run("sacct", &args, None)?)?;
        match state_for(&history, id)? {
            Some("COMPLETED") => Ok(SchedulerState::Completed),
            Some("TIMEOUT" | "NODE_FAIL" | "PREEMPTED" | "BOOT_FAIL") => {
                Ok(SchedulerState::Interrupted)
            }
            Some("CANCELLED" | "DEADLINE" | "FAILED" | "OUT_OF_MEMORY") => {
                Ok(SchedulerState::Blocked)
            }
            Some(
                "PENDING" | "RUNNING" | "SUSPENDED" | "REQUEUED" | "COMPLETING" | "REQUEUE_FED"
                | "REQUEUE_HOLD" | "CONFIGURING" | "STAGE_OUT",
            ) => Ok(SchedulerState::Active),
            _ => Err(invalid_response(
                "Slurm job has no unambiguous supported accounting state",
            )),
        }
    }
}

impl<R: CommandRunner> Slurm<R> {
    fn submit_job(&self, job: &JobSpec, tag: Option<&str>) -> io::Result<SlurmJobId> {
        job.validate()?;
        let mut args = vec![
            "--parsable".into(),
            "--no-requeue".into(),
            "--ntasks=1".into(),
            format!("--cpus-per-task={}", job.resources.cpu_cores),
            format!("--mem={}M", job.memory_mib()),
            format!(
                "--time={}",
                job.resources.walltime_seconds.get().div_ceil(60)
            ),
        ];
        if let Some(tag) = tag {
            args.push(format!("--job-name={tag}"));
        }
        if job.resources.accelerator_count > 0 {
            args.push(format!("--gpus={}", job.resources.accelerator_count));
        }
        let argv = std::iter::once(&job.executable)
            .chain(&job.arguments)
            .map(|arg| format!("'{}'", arg.replace('\'', "'\\''")))
            .collect::<Vec<_>>()
            .join(" ");
        let script = format!("#!/bin/sh\nexec {argv}\n");
        let args: Vec<_> = args.iter().map(String::as_str).collect();
        let reply = checked_stdout("sbatch", self.0.run("sbatch", &args, Some(&script))?)?;
        reply.trim().parse()
    }
}

impl<R: CommandRunner> PersistentScheduler for Slurm<R> {
    const BACKEND: &'static str = "slurm";

    fn submit_tagged(&self, job: &JobSpec, tag: &str) -> io::Result<Self::JobId> {
        validate_submission_tag(tag)?;
        self.submit_job(job, Some(tag))
    }

    fn find_submission(&self, tag: &str) -> io::Result<Option<Self::JobId>> {
        validate_submission_tag(tag)?;
        let name = format!("--job-name={tag}");
        let live = checked_stdout(
            "squeue",
            self.0.run(
                "squeue",
                &["--local", "--all", "--noheader", &name, "--format=%i|%j"],
                None,
            )?,
        )?;
        let history = checked_stdout(
            "sacct",
            self.0.run(
                "sacct",
                &[
                    "--noheader",
                    "--parsable2",
                    "--allocations",
                    "--local",
                    "--starttime=1970-01-01",
                    &name,
                    "--format=JobIDRaw,JobName%64",
                ],
                None,
            )?,
        )?;
        let ids = live
            .lines()
            .chain(history.lines())
            .filter(|line| !line.trim().is_empty())
            .map(|line| {
                let (id, name) = line
                    .split_once('|')
                    .ok_or_else(|| invalid_response("invalid Slurm submission record"))?;
                if name.trim() != tag {
                    return Err(invalid_response("mismatched Slurm submission tag"));
                }
                id.trim().parse()
            })
            .collect::<io::Result<Vec<_>>>()?;
        unique_submission(ids)
    }
}

fn state_for<'a>(output: &'a str, id: &SlurmJobId) -> io::Result<Option<&'a str>> {
    let mut lines = output.lines().filter(|line| !line.trim().is_empty());
    let Some(line) = lines.next() else {
        return Ok(None);
    };
    let (observed, state) = line
        .split_once('|')
        .ok_or_else(|| invalid_response("invalid Slurm state record"))?;
    if &observed.trim().parse::<SlurmJobId>()? != id
        || lines.next().is_some()
        || state.contains('|')
    {
        return Err(invalid_response(
            "ambiguous or mismatched Slurm state record",
        ));
    }
    let state = state
        .split_whitespace()
        .next()
        .ok_or_else(|| invalid_response("missing Slurm state"))?;
    Ok(Some(state.trim_end_matches('+')))
}
