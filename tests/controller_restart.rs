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
    matches: RefCell<Vec<(u64, String, bool)>>,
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
        let slurm_tag = args.iter().find_map(|arg| arg.strip_prefix("--job-name="));
        let condor_tag = args
            .windows(2)
            .find(|pair| pair[0] == "-constraint")
            .map(|pair| {
                pair[1]
                    .strip_prefix("GWComputeSubmission == \"")
                    .unwrap()
                    .strip_suffix('"')
                    .unwrap()
            });
        if let Some(tag) = slurm_tag.or(condor_tag) {
            let history = matches!(program, "sacct" | "condor_history");
            let matches = self.matches.borrow();
            let ids = matches
                .iter()
                .filter(|(_, key, archived)| key == tag && *archived == history);
            return if slurm_tag.is_some() {
                output(ids.map(|(id, _, _)| format!("{id}|{tag}\n")).collect())
            } else {
                let ads: Vec<_> = ids
                    .map(|(id, _, _)| {
                        serde_json::json!({
                            "ClusterId": id, "ProcId": 0, "GWComputeSubmission": tag,
                        })
                    })
                    .collect();
                output(serde_json::to_string(&ads).unwrap())
            };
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
    fn run(&self, program: &str, args: &[&str], input: Option<&str>) -> io::Result<Output> {
        let tag = match program {
            "squeue" => return output(String::new()),
            "sacct" => return output("1|TIMEOUT\n".into()),
            "condor_q" => return output("[]".into()),
            "condor_history" => {
                return output(
                    r#"[{"ClusterId":1,"ProcId":0,"JobStatus":4,"ExitBySignal":true}]"#.into(),
                )
            }
            "sbatch" => args
                .iter()
                .find_map(|arg| arg.strip_prefix("--job-name="))
                .unwrap(),
            "condor_submit" => input
                .unwrap()
                .lines()
                .find_map(|line| line.strip_prefix("+GWComputeSubmission = \""))
                .unwrap()
                .strip_suffix('"')
                .unwrap(),
            _ => panic!("unexpected command {program}"),
        };
        std::fs::write(self.0.join("simulated-accepted-tag"), tag).unwrap();
        std::process::exit(86);
    }
}

fn crash_child<S>(checkpoint: &CheckpointStore, scheduler: &S) -> !
where
    S: PersistentScheduler,
    S::JobId: Display + FromStr<Err = io::Error>,
{
    let mut controller = Controller::open(checkpoint, scheduler, SCOPE).unwrap();
    controller
        .resume_interrupted(|chunk| {
            assert_eq!(chunk.stream_id, 8);
            Ok(job())
        })
        .unwrap();
    panic!("child should have exited at the scheduler boundary");
}

fn verify_automatic_recovery<S>(
    path: &Path,
    scheduler: &S,
    simulator: &Simulator,
    previous_id: &str,
    accepted_id: &str,
    historical: bool,
) where
    S: PersistentScheduler,
    S::JobId: Display + FromStr<Err = io::Error>,
{
    let checkpoint = store(path);
    let mut controller = Controller::open(&checkpoint, scheduler, SCOPE).unwrap();
    assert_eq!(
        controller.attempt(8).unwrap(),
        &JobAttempt::SubmissionUnknown {
            previous_job_id: Some(previous_id.into())
        }
    );
    assert!(controller.submit_new(8, &job()).is_err());
    let absent = controller
        .resume_interrupted(|_| panic!("missing reply must not cause another submission"))
        .unwrap_err();
    assert_eq!(absent.kind(), ErrorKind::WouldBlock);
    let tag = std::fs::read_to_string(path.join("simulated-accepted-tag")).unwrap();

    // Two different matching scheduler IDs must leave the ledger ambiguous.
    simulator
        .matches
        .borrow_mut()
        .extend([(73, tag.clone(), false), (74, tag.clone(), true)]);
    let conflicting = controller
        .resume_interrupted(|_| panic!("conflict must not cause another submission"))
        .unwrap_err();
    assert_eq!(conflicting.kind(), ErrorKind::InvalidData);
    assert!(matches!(
        controller.attempt(8).unwrap(),
        JobAttempt::SubmissionUnknown { .. }
    ));
    assert_eq!(simulator.count.get(), 0);

    // One ID can appear in both views during the scheduler's transition.
    simulator.matches.borrow_mut().clear();
    simulator.matches.borrow_mut().push((73, tag.clone(), true));
    if historical {
        simulator
            .states
            .borrow_mut()
            .insert(73, SchedulerState::Completed);
        checkpoint
            .run_chunk(8, |_, _, file| file.write_all(b"accepted job output"))
            .unwrap();
    } else {
        simulator.matches.borrow_mut().push((73, tag, false));
        simulator
            .states
            .borrow_mut()
            .insert(73, SchedulerState::Active);
    }
    assert!(controller
        .resume_interrupted(|_| panic!("accepted job must not be submitted twice"))
        .unwrap()
        .is_empty());
    let expected = JobAttempt::Tracked {
        job_id: accepted_id.into(),
        last_state: Some(if historical {
            SchedulerState::Completed
        } else {
            SchedulerState::Active
        }),
    };
    assert_eq!(controller.attempt(8).unwrap(), &expected);
    drop(controller);
    let mut controller = Controller::open(&checkpoint, scheduler, SCOPE).unwrap();
    assert_eq!(controller.attempt(8).unwrap(), &expected);
    assert!(controller
        .resume_interrupted(|_| panic!("tracked job must not be submitted twice"))
        .unwrap()
        .is_empty());
    assert_eq!(simulator.count.get(), 0);
}

#[test]
fn crash_after_acceptance_recovers_slurm_and_htcondor_without_resubmitting() {
    const CHILD: &str = "GW_COMPUTE_RESTART_TEST_DIRECTORY";
    const BACKEND: &str = "GW_COMPUTE_RESTART_TEST_BACKEND";
    if let Some(path) = std::env::var_os(CHILD) {
        let path = Path::new(&path);
        let checkpoint = store(path);
        if std::env::var(BACKEND).unwrap() == "slurm" {
            crash_child(&checkpoint, &Slurm(CrashAfterAcceptance(path)));
        }
        crash_child(&checkpoint, &HtCondor(CrashAfterAcceptance(path)));
    }
    for backend in ["slurm", "htcondor"] {
        let dir = tempfile::tempdir().unwrap();
        {
            let checkpoint = store(dir.path());
            let simulator = Simulator::default();
            let slurm = Slurm(&simulator);
            let htcondor = HtCondor(&simulator);
            if backend == "slurm" {
                Controller::open(&checkpoint, &slurm, SCOPE)
                    .unwrap()
                    .submit_new(8, &job())
                    .unwrap();
            } else {
                Controller::open(&checkpoint, &htcondor, SCOPE)
                    .unwrap()
                    .submit_new(8, &job())
                    .unwrap();
            }
        }
        let status = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "crash_after_acceptance_recovers_slurm_and_htcondor_without_resubmitting",
            ])
            .env(CHILD, dir.path())
            .env(BACKEND, backend)
            .status()
            .unwrap();
        assert_eq!(status.code(), Some(86));

        let simulator = Simulator::default();
        if backend == "slurm" {
            verify_automatic_recovery(dir.path(), &Slurm(&simulator), &simulator, "1", "73", false);
        } else {
            verify_automatic_recovery(
                dir.path(),
                &HtCondor(&simulator),
                &simulator,
                "1.0",
                "73.0",
                true,
            );
        }
    }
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

#[test]
fn legacy_ambiguous_attempt_without_a_tag_still_requires_explicit_reconciliation() {
    let dir = tempfile::tempdir().unwrap();
    let checkpoint = store(dir.path());
    let simulator = Simulator::default();
    let scheduler = Slurm(&simulator);
    drop(Controller::open(&checkpoint, &scheduler, SCOPE).unwrap());
    // Reproduce a v1 ledger written before submission tags existed.
    let path = dir.path().join("scheduler-attempts.json");
    let mut ledger: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    ledger["jobs"][0]["attempt"] = serde_json::json!({
        "kind": "submission_unknown", "previous_job_id": "42",
    });
    std::fs::write(path, serde_json::to_vec(&ledger).unwrap()).unwrap();

    let mut controller = Controller::open(&checkpoint, &scheduler, SCOPE).unwrap();
    let error = controller
        .resume_interrupted(|_| panic!("legacy attempt has no lookup key"))
        .unwrap_err();
    assert!(error.to_string().contains("legacy unknown submission"));
    assert_eq!(simulator.count.get(), 0);
    controller.reconcile_submission(4, None).unwrap();
    assert_eq!(
        controller.attempt(4).unwrap(),
        &JobAttempt::Tracked {
            job_id: "42".into(),
            last_state: None
        },
    );
}
