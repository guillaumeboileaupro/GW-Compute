// SPDX-License-Identifier: GPL-3.0-only
use gw_compute::checkpoint::{CheckpointStore, SchedulerState};
use gw_compute::controller::{Controller, JobAttempt, PersistentScheduler};
use gw_compute::run_manifest::RunManifest;
use gw_compute::scheduler::{CommandRunner, HtCondor, JobSpec, Slurm};
use gw_compute::JobResources;
use std::cell::{Cell, RefCell};
use std::collections::BTreeMap;
use std::fmt::Display;
use std::io::{self, ErrorKind, Write};
use std::os::unix::process::ExitStatusExt;
use std::path::Path;
use std::process::{Command, ExitStatus, Output};
use std::str::FromStr;

const FIXTURE: &str = include_str!("fixtures/gw-core-run-v1.json");
const SCOPE: &str = "test-endpoint/test-account";

fn store(path: &Path) -> CheckpointStore {
    CheckpointStore::open(path, RunManifest::from_json(FIXTURE).unwrap()).unwrap()
}

fn job() -> JobSpec {
    JobSpec {
        executable: "/shared/test-worker".into(),
        arguments: vec!["synthetic".into()],
        resources: JobResources::new(1, 1024, 60, 0).unwrap(),
    }
}

fn output(text: String) -> io::Result<Output> {
    Ok(Output {
        status: ExitStatus::from_raw(0),
        stdout: text.into_bytes(),
        stderr: Vec::new(),
    })
}

#[derive(Default)]
struct Simulator {
    count: Cell<u64>,
    states: RefCell<BTreeMap<u64, SchedulerState>>,
}

impl CommandRunner for &Simulator {
    fn run(&self, program: &str, args: &[&str], input: Option<&str>) -> io::Result<Output> {
        if matches!(program, "sbatch" | "condor_submit") {
            assert!(input.is_some());
            let id = self.count.get() + 1;
            self.count.set(id);
            self.states.borrow_mut().insert(id, SchedulerState::Active);
            return output(if program == "sbatch" {
                format!("{id}\n")
            } else {
                format!("{id}.0 - {id}.0\n")
            });
        }
        let states = self.states.borrow();
        match program {
            "squeue" | "sacct" => {
                let id = args
                    .iter()
                    .find_map(|arg| arg.strip_prefix("--jobs="))
                    .unwrap()
                    .parse::<u64>()
                    .unwrap();
                let result = match (program, states[&id]) {
                    ("squeue", SchedulerState::Active) => format!("{id}|RUNNING\n"),
                    ("squeue", _) => String::new(),
                    ("sacct", SchedulerState::Completed) => format!("{id}|COMPLETED\n"),
                    ("sacct", SchedulerState::Interrupted) => format!("{id}|TIMEOUT\n"),
                    _ => panic!("unexpected Slurm state"),
                };
                output(result)
            }
            "condor_q" | "condor_history" => {
                let id: u64 = args[0].strip_suffix(".0").unwrap().parse().unwrap();
                let fields = match (program, states[&id]) {
                    ("condor_q", SchedulerState::Active) => r#""JobStatus":2"#,
                    ("condor_q", _) => return output("[]".into()),
                    ("condor_history", SchedulerState::Completed) => {
                        r#""JobStatus":4,"ExitBySignal":false,"ExitCode":0"#
                    }
                    ("condor_history", SchedulerState::Interrupted) => {
                        r#""JobStatus":4,"ExitBySignal":true"#
                    }
                    _ => panic!("unexpected HTCondor state"),
                };
                output(format!(r#"[{{"ClusterId":{id},"ProcId":0,{fields}}}]"#))
            }
            _ => panic!("unexpected command {program}"),
        }
    }
}

fn verify_restart<S: PersistentScheduler>(scheduler: &S, simulator: &Simulator, replacement: &str)
where
    S::JobId: Display + FromStr<Err = io::Error>,
{
    let dir = tempfile::tempdir().unwrap();
    {
        let checkpoint = store(dir.path());
        let mut controller = Controller::open(&checkpoint, scheduler, SCOPE).unwrap();
        for stream in [4, 8, 9] {
            controller.submit_new(stream, &job()).unwrap();
        }
        simulator
            .states
            .borrow_mut()
            .insert(1, SchedulerState::Completed);
        simulator
            .states
            .borrow_mut()
            .insert(2, SchedulerState::Interrupted);
        checkpoint
            .run_chunk(4, |_, _, file| {
                file.write_all(b"existing scientific result")
            })
            .unwrap();
        assert_eq!(controller.poll(8).unwrap(), SchedulerState::Interrupted);
        assert!(
            matches!(Controller::open(&checkpoint, scheduler, SCOPE), Err(err) if err.kind() == ErrorKind::WouldBlock)
        );
    }
    {
        let checkpoint = store(dir.path());
        let mut controller = Controller::open(&checkpoint, scheduler, SCOPE).unwrap();
        assert!(matches!(
            controller.attempt(8).unwrap(),
            JobAttempt::Tracked {
                last_state: Some(SchedulerState::Interrupted),
                ..
            }
        ));
        assert_eq!(
            controller
                .resume_interrupted(|chunk| {
                    assert_eq!(chunk.stream_id, 8);
                    Ok(job())
                })
                .unwrap(),
            [8]
        );
    }
    let checkpoint = store(dir.path());
    let mut controller = Controller::open(&checkpoint, scheduler, SCOPE).unwrap();
    assert_eq!(
        controller.attempt(8).unwrap(),
        &JobAttempt::Tracked {
            job_id: replacement.into(),
            last_state: None
        }
    );
    assert!(controller
        .resume_interrupted(|_| panic!("duplicate submission"))
        .unwrap()
        .is_empty());
    assert_eq!(simulator.count.get(), 4);
    assert_eq!(
        std::fs::read(checkpoint.completed_artifact(4).unwrap().unwrap()).unwrap(),
        b"existing scientific result"
    );
    drop(controller);
    assert!(Controller::open(&checkpoint, scheduler, "wrong-scope").is_err());
    let controller = Controller::open(&checkpoint, scheduler, SCOPE).unwrap();
    assert_eq!(
        controller.attempt(8).unwrap(),
        &JobAttempt::Tracked {
            job_id: replacement.into(),
            last_state: Some(SchedulerState::Active)
        }
    );
}

#[test]
fn slurm_reopens_saved_jobs_without_duplicates() {
    let simulator = Simulator::default();
    verify_restart(&Slurm(&simulator), &simulator, "4");
}

#[test]
fn htcondor_reopens_saved_jobs_without_duplicates() {
    let simulator = Simulator::default();
    verify_restart(&HtCondor(&simulator), &simulator, "4.0");
}

struct CrashAfterAcceptance<'a>(&'a Path);

impl CommandRunner for CrashAfterAcceptance<'_> {
    fn run(&self, program: &str, _: &[&str], input: Option<&str>) -> io::Result<Output> {
        match program {
            "squeue" => output(String::new()),
            "sacct" => output("1|TIMEOUT\n".into()),
            "sbatch" => {
                assert!(input.is_some());
                std::fs::write(self.0.join("simulated-accepted-id"), b"73").unwrap();
                // Simulate process loss before the scheduler reply reaches the controller.
                std::process::exit(86);
            }
            _ => panic!("unexpected command {program}"),
        }
    }
}

#[test]
fn crash_after_acceptance_requires_reconciliation_before_resubmission() {
    const CHILD: &str = "GW_COMPUTE_RESTART_TEST_DIRECTORY";
    if let Some(path) = std::env::var_os(CHILD) {
        let path = Path::new(&path);
        let checkpoint = store(path);
        let scheduler = Slurm(CrashAfterAcceptance(path));
        let mut controller = Controller::open(&checkpoint, &scheduler, SCOPE).unwrap();
        controller
            .resume_interrupted(|chunk| {
                assert_eq!(chunk.stream_id, 8);
                Ok(job())
            })
            .unwrap();
        panic!("child should have exited at the scheduler boundary");
    }
    let dir = tempfile::tempdir().unwrap();
    {
        let checkpoint = store(dir.path());
        let simulator = Simulator::default();
        let scheduler = Slurm(&simulator);
        let mut controller = Controller::open(&checkpoint, &scheduler, SCOPE).unwrap();
        controller.submit_new(8, &job()).unwrap();
    }
    let status = Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "crash_after_acceptance_requires_reconciliation_before_resubmission",
        ])
        .env(CHILD, dir.path())
        .status()
        .unwrap();
    assert_eq!(status.code(), Some(86));

    let checkpoint = store(dir.path());
    let simulator = Simulator::default();
    simulator
        .states
        .borrow_mut()
        .insert(73, SchedulerState::Active);
    let scheduler = Slurm(&simulator);
    let mut controller = Controller::open(&checkpoint, &scheduler, SCOPE).unwrap();
    assert_eq!(
        controller.attempt(8).unwrap(),
        &JobAttempt::SubmissionUnknown {
            previous_job_id: Some("1".into())
        }
    );
    assert!(controller.submit_new(8, &job()).is_err());
    assert!(controller
        .resume_interrupted(|_| panic!("ambiguous attempt must not retry"))
        .is_err());
    assert_eq!(simulator.count.get(), 0);

    let id = std::fs::read_to_string(dir.path().join("simulated-accepted-id")).unwrap();
    controller
        .reconcile_submission(8, Some(id.parse().unwrap()))
        .unwrap();
    drop(controller);
    let mut controller = Controller::open(&checkpoint, &scheduler, SCOPE).unwrap();
    assert!(controller
        .resume_interrupted(|_| panic!("reconciled live attempt must not retry"))
        .unwrap()
        .is_empty());
    assert_eq!(simulator.count.get(), 0);
}

#[test]
fn missing_initialized_ledger_is_not_reset() {
    let dir = tempfile::tempdir().unwrap();
    let checkpoint = store(dir.path());
    let simulator = Simulator::default();
    let slurm = Slurm(&simulator);
    let condor = HtCondor(&simulator);
    drop(Controller::open(&checkpoint, &slurm, SCOPE).unwrap());
    assert!(Controller::open(&checkpoint, &condor, SCOPE).is_err());
    std::fs::remove_file(dir.path().join("scheduler-attempts.json")).unwrap();
    assert!(
        matches!(Controller::open(&checkpoint, &slurm, SCOPE), Err(error) if error.kind() == ErrorKind::NotFound)
    );
    assert_eq!(simulator.count.get(), 0);
}
