// SPDX-License-Identifier: GPL-3.0-only
use gw_compute::checkpoint::{CheckpointStore, ChunkObservation, ChunkOutcome, SchedulerState};
use gw_compute::run_manifest::{ChunkManifest, RunManifest};
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::fs;
use std::io::{self, ErrorKind, Write};

const IDS: [u64; 8] = [4, 8, 9, 10, 11, 12, 13, 14];

fn run() -> RunManifest {
    let mut document: Value =
        serde_json::from_str(include_str!("fixtures/gw-core-run-v1.json")).unwrap();
    document["item_count"] = json!(IDS.len());
    document["chunks"] = json!(IDS
        .iter()
        .enumerate()
        .map(|(index, id)| { json!({"start": index, "stop": index + 1, "stream_id": id}) })
        .collect::<Vec<_>>());
    RunManifest::from_json(&document.to_string()).unwrap()
}

trait SimulatedState: Copy {
    const QUEUED: Self;
    const FINISHED: Self;

    fn observe(self) -> SchedulerState;
}

#[derive(Clone, Copy)]
enum Slurm {
    Completed,
    Timeout,
    Requeued,
    Running,
    NodeFail,
    Suspended,
    NotSubmitted,
}

impl SimulatedState for Slurm {
    const QUEUED: Self = Self::Requeued;
    const FINISHED: Self = Self::Completed;

    fn observe(self) -> SchedulerState {
        match self {
            Self::Completed => SchedulerState::Completed,
            Self::Timeout | Self::NodeFail => SchedulerState::Interrupted,
            Self::Requeued | Self::Running | Self::Suspended => SchedulerState::Active,
            Self::NotSubmitted => SchedulerState::NotSubmitted,
        }
    }
}

#[derive(Clone, Copy)]
enum HtCondor {
    Completed { exit_by_signal: bool },
    Idle,
    Running,
    Held,
    NotSubmitted,
}

impl SimulatedState for HtCondor {
    const QUEUED: Self = Self::Idle;
    const FINISHED: Self = Self::Completed {
        exit_by_signal: false,
    };

    fn observe(self) -> SchedulerState {
        match self {
            Self::Completed {
                exit_by_signal: false,
            } => SchedulerState::Completed,
            // The simulator supplies a terminal history record with no automatic retry.
            Self::Completed {
                exit_by_signal: true,
            } => SchedulerState::Interrupted,
            Self::Idle | Self::Running | Self::Held => SchedulerState::Active,
            Self::NotSubmitted => SchedulerState::NotSubmitted,
        }
    }
}

fn write_output(run: &RunManifest, chunk: &ChunkManifest, file: &mut fs::File) -> io::Result<()> {
    writeln!(
        file,
        "{}:{}:{}:{}..{}",
        run.rng_algorithm(),
        run.rng_seed(),
        chunk.stream_id,
        chunk.start,
        chunk.stop
    )
}

fn snapshot<S: SimulatedState>(states: &BTreeMap<u64, S>) -> Vec<ChunkObservation> {
    states
        .iter()
        .rev()
        .map(|(&stream_id, state)| ChunkObservation {
            stream_id,
            state: state.observe(),
        })
        .collect()
}

fn verify_restart<S: SimulatedState>(states: [S; IDS.len()]) {
    let dir = tempfile::tempdir().unwrap();
    let store = CheckpointStore::open(dir.path(), run()).unwrap();
    let mut scheduler: BTreeMap<_, _> = IDS.into_iter().zip(states).collect();
    for id in [4, 11] {
        assert_eq!(
            store.run_chunk(id, write_output).unwrap(),
            ChunkOutcome::Committed
        );
    }
    let preserved: Vec<_> = [4, 11]
        .map(|id| {
            let path = store.completed_artifact(id).unwrap().unwrap();
            let data = fs::read(&path).unwrap();
            (path, data)
        })
        .into();
    store
        .run_chunk(8, |_, _, file| {
            file.write_all(b"block interrupted mid-write")?;
            Err(io::Error::other("simulated worker interruption"))
        })
        .unwrap_err();
    assert!(store.completed_artifact(8).unwrap().is_none());
    drop(store);

    let manifest = run();
    let store = CheckpointStore::open(dir.path(), run()).unwrap();
    let pending = store
        .interrupted_chunks(&manifest, &snapshot(&scheduler))
        .unwrap();
    let submissions: Vec<_> = pending.iter().map(|chunk| chunk.stream_id).collect();
    assert_eq!(submissions, [8, 12]);
    for id in &submissions {
        scheduler.insert(*id, S::QUEUED);
    }
    // A second controller pass sees the accepted submissions in the queue.
    assert!(store
        .interrupted_chunks(&manifest, &snapshot(&scheduler))
        .unwrap()
        .is_empty());

    let clean_dir = tempfile::tempdir().unwrap();
    let clean = CheckpointStore::open(clean_dir.path(), run()).unwrap();
    for id in submissions {
        assert_eq!(
            store.run_chunk(id, write_output).unwrap(),
            ChunkOutcome::Committed
        );
        scheduler.insert(id, S::FINISHED);
        clean.run_chunk(id, write_output).unwrap();
        let read = |state: &CheckpointStore| {
            fs::read(state.completed_artifact(id).unwrap().unwrap()).unwrap()
        };
        assert_eq!(read(&store), read(&clean));
    }
    assert!(store
        .interrupted_chunks(&manifest, &snapshot(&scheduler))
        .unwrap()
        .is_empty());
    for id in [9, 10, 13, 14] {
        assert!(store.completed_artifact(id).unwrap().is_none());
    }
    for (path, original) in preserved {
        assert_eq!(fs::read(path).unwrap(), original);
    }
}

#[test]
fn slurm_simulator_relaunches_only_terminal_interrupted_chunks() {
    verify_restart([
        Slurm::Completed,
        Slurm::Timeout,
        Slurm::Requeued,
        Slurm::Running,
        Slurm::Timeout,
        Slurm::NodeFail,
        Slurm::Suspended,
        Slurm::NotSubmitted,
    ]);
}

#[test]
fn htcondor_simulator_relaunches_only_terminal_interrupted_chunks() {
    let interrupted = HtCondor::Completed {
        exit_by_signal: true,
    };
    verify_restart([
        HtCondor::FINISHED,
        interrupted,
        HtCondor::Idle,
        HtCondor::Running,
        interrupted,
        interrupted,
        HtCondor::Held,
        HtCondor::NotSubmitted,
    ]);
}

#[test]
fn rejects_incomplete_duplicate_foreign_or_inconsistent_snapshots() {
    let dir = tempfile::tempdir().unwrap();
    let store = CheckpointStore::open(dir.path(), run()).unwrap();
    let manifest = run();
    let complete = IDS.map(|stream_id| ChunkObservation {
        stream_id,
        state: SchedulerState::Interrupted,
    });
    assert_eq!(
        store
            .interrupted_chunks(&manifest, &complete[..7])
            .unwrap_err()
            .kind(),
        ErrorKind::InvalidInput
    );
    let mut invalid = complete;
    invalid[1] = invalid[0];
    assert_eq!(
        store
            .interrupted_chunks(&manifest, &invalid)
            .unwrap_err()
            .kind(),
        ErrorKind::InvalidInput
    );
    let mut extra = complete.to_vec();
    extra.push(ChunkObservation {
        stream_id: 99,
        state: SchedulerState::Active,
    });
    assert_eq!(
        store
            .interrupted_chunks(&manifest, &extra)
            .unwrap_err()
            .kind(),
        ErrorKind::InvalidInput
    );
    let other_json = manifest
        .to_json()
        .unwrap()
        .replace("\"rng_seed\":73", "\"rng_seed\":74");
    let other = RunManifest::from_json(&other_json).unwrap();
    assert_eq!(
        store
            .interrupted_chunks(&other, &complete)
            .unwrap_err()
            .kind(),
        ErrorKind::InvalidInput
    );

    invalid = complete;
    invalid[0].state = SchedulerState::Completed;
    assert_eq!(
        store
            .interrupted_chunks(&manifest, &invalid)
            .unwrap_err()
            .kind(),
        ErrorKind::InvalidData
    );
    assert!(store.completed_artifact(8).unwrap().is_none());
}
