// SPDX-License-Identifier: GPL-3.0-only
use gw_compute::checkpoint::{CheckpointStore, SchedulerState};
use gw_compute::run_manifest::{ChunkManifest, RunManifest};
use gw_compute::scheduler::{
    resume_interrupted, submit_new, Attempt, CommandRunner, HtCondor, JobSpec, ProcessRunner,
    ScheduledChunk, Scheduler, Slurm,
};
use gw_compute::JobResources;
use std::cell::RefCell;
use std::collections::VecDeque;
use std::io::{self, ErrorKind, Write};
use std::os::unix::process::ExitStatusExt;
use std::process::{ExitStatus, Output};

const CORE_RUN: &str = include_str!("fixtures/gw-core-run-v1.json");

struct Reply {
    program: &'static str,
    args: Vec<String>,
    input: Option<String>,
    stdout: String,
    stderr: String,
    code: i32,
}

impl Reply {
    fn new(program: &'static str, args: &[&str], stdout: &str) -> Self {
        Self {
            program,
            args: args.iter().map(|arg| (*arg).into()).collect(),
            input: None,
            stdout: stdout.into(),
            stderr: String::new(),
            code: 0,
        }
    }

    fn input(mut self, value: &str) -> Self {
        self.input = Some(value.into());
        self
    }

    fn failure(mut self, stderr: &str) -> Self {
        self.stderr = stderr.into();
        self.code = 1;
        self
    }
}

struct ScriptedRunner(RefCell<VecDeque<Reply>>);

impl ScriptedRunner {
    fn new(replies: impl Into<VecDeque<Reply>>) -> Self {
        Self(RefCell::new(replies.into()))
    }

    fn assert_done(&self) {
        assert!(
            self.0.borrow().is_empty(),
            "expected scheduler commands were not called"
        );
    }
}

impl CommandRunner for ScriptedRunner {
    fn run(&self, program: &str, args: &[&str], input: Option<&str>) -> io::Result<Output> {
        let reply = self
            .0
            .borrow_mut()
            .pop_front()
            .unwrap_or_else(|| panic!("unexpected command: {program} {args:?}"));
        assert_eq!(program, reply.program);
        assert_eq!(args, reply.args);
        assert_eq!(input, reply.input.as_deref());
        Ok(Output {
            status: ExitStatus::from_raw(reply.code << 8),
            stdout: reply.stdout.into_bytes(),
            stderr: reply.stderr.into_bytes(),
        })
    }
}

fn job(chunk: &ChunkManifest) -> JobSpec {
    JobSpec {
        executable: "/shared/gw-worker".into(),
        arguments: vec![
            format!("{}:{}", chunk.start, chunk.stop),
            format!("stream={}", chunk.stream_id),
            "label: 'test' \"quoted\"".into(),
            "".into(),
        ],
        resources: JobResources::new(4, 1024 * 1024 + 1, 61, 2).unwrap(),
    }
}

fn slurm_submit(chunk: &ChunkManifest, id: &str) -> Reply {
    let args = [
        "--parsable",
        "--no-requeue",
        "--ntasks=1",
        "--cpus-per-task=4",
        "--mem=2M",
        "--time=2",
        "--gpus=2",
    ];
    let command = format!(
        "#!/bin/sh\nexec '/shared/gw-worker' '{}:{}' 'stream={}' 'label: '\\''test'\\'' \"quoted\"' ''\n",
        chunk.start, chunk.stop, chunk.stream_id
    );
    Reply::new("sbatch", &args, id).input(&command)
}

fn slurm_live(id: &str, stdout: &str) -> Reply {
    Reply::new(
        "squeue",
        &[
            "--local",
            "--noheader",
            &format!("--jobs={id}"),
            "--format=%i|%T",
        ],
        stdout,
    )
}

fn slurm_history(id: &str, stdout: &str) -> Reply {
    Reply::new(
        "sacct",
        &[
            "--noheader",
            "--parsable2",
            "--allocations",
            &format!("--jobs={id}"),
            "--format=JobIDRaw,State%32",
        ],
        stdout,
    )
}

fn condor_submit(chunk: &ChunkManifest, id: &str) -> Reply {
    let expected = format!(
        concat!(
            "universe = vanilla\nexecutable = /shared/gw-worker\n",
            "arguments = \"'{}:{}' 'stream={}' 'label: ''test'' \"\"quoted\"\"' ''\"\n",
            "should_transfer_files = NO\ntransfer_executable = False\n",
            "request_cpus = 4\nrequest_memory = 2MB\nrequest_gpus = 2\n",
            "allowed_execute_duration = 61\nmax_retries = 0\nqueue 1\n",
        ),
        chunk.start, chunk.stop, chunk.stream_id
    );
    Reply::new(
        "condor_submit",
        &["-terse", "-single-cluster", "-maxjobs", "1", "-"],
        id,
    )
    .input(&expected)
}

fn condor_query(program: &'static str, id: &str, stdout: &str) -> Reply {
    Reply::new(
        program,
        &[
            id,
            "-json",
            "-attributes",
            "ClusterId,ProcId,JobStatus,ExitBySignal,ExitCode",
        ],
        stdout,
    )
}

fn condor_live(id: &str, stdout: &str) -> Reply {
    condor_query("condor_q", id, stdout)
}

fn condor_history(id: &str, stdout: &str) -> Reply {
    condor_query("condor_history", id, stdout)
}

fn exercise_resume<S: Scheduler>(
    scheduler: &S,
    manifest: &RunManifest,
) -> Vec<ScheduledChunk<S::JobId>> {
    let directory = tempfile::tempdir().unwrap();
    let store =
        CheckpointStore::open(directory.path(), RunManifest::from_json(CORE_RUN).unwrap()).unwrap();
    let mut attempts: Vec<_> = manifest
        .chunks()
        .iter()
        .map(|chunk| {
            let mut attempt = Attempt::NotSubmitted;
            submit_new(scheduler, &mut attempt, &job(chunk)).unwrap();
            ScheduledChunk {
                stream_id: chunk.stream_id,
                attempt,
            }
        })
        .collect();
    store
        .run_chunk(4, |_, _, output| output.write_all(b"completed"))
        .unwrap();

    let retried = resume_interrupted(scheduler, &store, manifest, &mut attempts, |chunk| {
        assert_eq!(
            (*chunk, manifest.rng_seed()),
            (
                ChunkManifest {
                    start: 2,
                    stop: 4,
                    stream_id: 8
                },
                73
            )
        );
        Ok(job(chunk))
    })
    .unwrap();
    assert_eq!(retried, [8]);
    assert!(
        resume_interrupted(scheduler, &store, manifest, &mut attempts, |_| {
            panic!("live replacement must not be submitted twice")
        })
        .unwrap()
        .is_empty()
    );
    assert_eq!(
        std::fs::read(store.completed_artifact(4).unwrap().unwrap()).unwrap(),
        b"completed"
    );
    attempts
}

#[test]
fn slurm_submits_tracks_and_replaces_only_the_interrupted_job() {
    let manifest = RunManifest::from_json(CORE_RUN).unwrap();
    let chunks = manifest.chunks();
    let runner = ScriptedRunner::new([
        slurm_submit(&chunks[0], "104\n"),
        slurm_submit(&chunks[1], "108\n"),
        slurm_submit(&chunks[2], "109\n"),
        slurm_live("104", "").failure("slurm_load_jobs error: Invalid job id specified\n"),
        slurm_history("104", "104|COMPLETED\n"),
        slurm_live("108", ""),
        slurm_history("108", "108|TIMEOUT\n"),
        slurm_live("109", "109|RUNNING\n"),
        slurm_live("108", ""),
        slurm_history("108", "108|TIMEOUT\n"),
        slurm_submit(&chunks[1], "208\n"),
        slurm_live("104", ""),
        slurm_history("104", "104|COMPLETED\n"),
        slurm_live("208", "208|PENDING\n"),
        slurm_live("109", "109|RUNNING\n"),
    ]);
    let scheduler = Slurm(runner);
    let attempts = exercise_resume(&scheduler, &manifest);
    assert_eq!(
        attempts[1].attempt,
        Attempt::Tracked("208".parse().unwrap())
    );
    scheduler.0.assert_done();
}

#[test]
fn htcondor_submits_tracks_and_replaces_only_the_interrupted_job() {
    let manifest = RunManifest::from_json(CORE_RUN).unwrap();
    let chunks = manifest.chunks();
    let finished =
        r#"[{"ClusterId":104,"ProcId":0,"JobStatus":4,"ExitBySignal":false,"ExitCode":0}]"#;
    let interrupted = r#"[{"ClusterId":108,"ProcId":0,"JobStatus":4,"ExitBySignal":true}]"#;
    let held = r#"[{"ClusterId":109,"ProcId":0,"JobStatus":5}]"#;
    let idle = r#"[{"ClusterId":208,"ProcId":0,"JobStatus":1}]"#;
    let runner = ScriptedRunner::new([
        condor_submit(&chunks[0], "104.0 - 104.0\n"),
        condor_submit(&chunks[1], "108.0 - 108.0\n"),
        condor_submit(&chunks[2], "109.0 - 109.0\n"),
        condor_live("104.0", "[]"),
        condor_history("104.0", finished),
        condor_live("108.0", "[]"),
        condor_history("108.0", interrupted),
        condor_live("109.0", held),
        condor_live("108.0", "[]"),
        condor_history("108.0", interrupted),
        condor_submit(&chunks[1], "208.0 - 208.0\n"),
        condor_live("104.0", "[]"),
        condor_history("104.0", finished),
        condor_live("208.0", idle),
        condor_live("109.0", held),
    ]);
    let scheduler = HtCondor(runner);
    let attempts = exercise_resume(&scheduler, &manifest);
    assert_eq!(
        attempts[1].attempt,
        Attempt::Tracked("208.0".parse().unwrap())
    );
    scheduler.0.assert_done();
}

#[test]
fn ambiguous_submit_is_not_replayed_and_prior_success_is_retained() {
    let manifest = RunManifest::from_json(CORE_RUN).unwrap();
    let dir = tempfile::tempdir().unwrap();
    let store =
        CheckpointStore::open(dir.path(), RunManifest::from_json(CORE_RUN).unwrap()).unwrap();
    let mut attempts = [
        ScheduledChunk {
            stream_id: 4,
            attempt: Attempt::Tracked("14".parse().unwrap()),
        },
        ScheduledChunk {
            stream_id: 8,
            attempt: Attempt::Tracked("18".parse().unwrap()),
        },
        ScheduledChunk {
            stream_id: 9,
            attempt: Attempt::NotSubmitted,
        },
    ];
    let scheduler = Slurm(ScriptedRunner::new([
        slurm_live("14", ""),
        slurm_history("14", "14|NODE_FAIL\n"),
        slurm_live("18", ""),
        slurm_history("18", "18|TIMEOUT\n"),
        slurm_live("14", ""),
        slurm_history("14", "14|NODE_FAIL\n"),
        slurm_submit(&manifest.chunks()[0], "24\n"),
        slurm_live("18", ""),
        slurm_history("18", "18|TIMEOUT\n"),
        slurm_submit(&manifest.chunks()[1], "submission reply lost\n"),
        slurm_live("24", "24|PENDING\n"),
    ]));
    assert!(
        resume_interrupted(&scheduler, &store, &manifest, &mut attempts, |chunk| Ok(
            job(chunk)
        ))
        .is_err()
    );
    assert_eq!(attempts[0].attempt, Attempt::Tracked("24".parse().unwrap()));
    assert_eq!(attempts[1].attempt, Attempt::SubmissionUnknown);
    let error =
        resume_interrupted(&scheduler, &store, &manifest, &mut attempts, |_| panic!()).unwrap_err();
    assert!(error
        .to_string()
        .contains("reconcile unknown scheduler submission"));
    scheduler.0.assert_done();
}

#[test]
fn polling_rejects_missing_records_mismatched_ids_and_command_failure() {
    let slurm = Slurm(ScriptedRunner::new([
        slurm_live("10", "").failure("controller unavailable"),
        slurm_live("10", ""),
        slurm_history("10", ""),
        slurm_live("10", ""),
        slurm_history("10", "10|CANCELLED by 123\n"),
    ]));
    let id = "10".parse().unwrap();
    assert!(slurm.poll(&id).is_err());
    assert_eq!(slurm.poll(&id).unwrap_err().kind(), ErrorKind::InvalidData);
    assert_eq!(slurm.poll(&id).unwrap(), SchedulerState::Blocked);
    slurm.0.assert_done();

    let condor = HtCondor(ScriptedRunner::new([
        condor_live("10.0", r#"[{"ClusterId":10,"ProcId":1,"JobStatus":2}]"#),
        condor_live("10.0", "[]"),
        condor_history("10.0", "[]"),
        condor_live("10.0", "[]"),
        condor_history(
            "10.0",
            r#"[{"ClusterId":10,"ProcId":0,"JobStatus":4,"ExitBySignal":false,"ExitCode":1}]"#,
        ),
    ]));
    let id = "10.0".parse().unwrap();
    assert_eq!(condor.poll(&id).unwrap_err().kind(), ErrorKind::InvalidData);
    assert_eq!(condor.poll(&id).unwrap_err().kind(), ErrorKind::InvalidData);
    assert_eq!(condor.poll(&id).unwrap(), SchedulerState::Blocked);
    condor.0.assert_done();
}

#[test]
fn reject_unsafe_arguments_and_run_process_with_stdin_without_shell() {
    let condor = HtCondor(ScriptedRunner::new([]));
    let mut spec = job(&RunManifest::from_json(CORE_RUN).unwrap().chunks()[0]);
    spec.arguments.push("$(ClusterId)".into());
    assert_eq!(
        condor.submit(&spec).unwrap_err().kind(),
        ErrorKind::InvalidInput
    );
    let slurm = Slurm(ScriptedRunner::new([]));
    spec.arguments.push("line\nbreak".into());
    assert_eq!(
        slurm.submit(&spec).unwrap_err().kind(),
        ErrorKind::InvalidInput
    );

    let input = "job input with spaces and \\$(shell metacharacters)\n";
    let output = ProcessRunner.run("/bin/cat", &[], Some(input)).unwrap();
    assert!(output.status.success());
    assert_eq!(output.stdout, input.as_bytes());
}

#[test]
fn does_not_resubmit_when_scheduler_requeues_before_final_check() {
    let manifest = RunManifest::from_json(CORE_RUN).unwrap();
    let dir = tempfile::tempdir().unwrap();
    let store =
        CheckpointStore::open(dir.path(), RunManifest::from_json(CORE_RUN).unwrap()).unwrap();
    let mut attempts = [
        ScheduledChunk {
            stream_id: 4,
            attempt: Attempt::NotSubmitted,
        },
        ScheduledChunk {
            stream_id: 8,
            attempt: Attempt::Tracked("18".parse().unwrap()),
        },
        ScheduledChunk {
            stream_id: 9,
            attempt: Attempt::NotSubmitted,
        },
    ];
    let scheduler = Slurm(ScriptedRunner::new([
        slurm_live("18", ""),
        slurm_history("18", "18|PREEMPTED\n"),
        slurm_live("18", "18|PENDING\n"),
    ]));
    assert!(
        resume_interrupted(&scheduler, &store, &manifest, &mut attempts, |_| {
            panic!("job was requeued by Slurm")
        })
        .unwrap()
        .is_empty()
    );
    assert_eq!(attempts[1].attempt, Attempt::Tracked("18".parse().unwrap()));
    scheduler.0.assert_done();
}
