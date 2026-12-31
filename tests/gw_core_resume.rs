// SPDX-License-Identifier: GPL-3.0-only
use gw_compute::checkpoint::{CheckpointStore, ChunkOutcome};
use gw_compute::run_manifest::{ChunkManifest, RunManifest};
use serde_json::{json, Value};
use std::fs;
use std::io::{self, ErrorKind, Write};
use std::sync::{Arc, Barrier};
use std::thread;

const CORE_FIXTURE: &str = include_str!("fixtures/gw-core-run-v1.json");

fn run() -> RunManifest {
    RunManifest::from_json(CORE_FIXTURE).unwrap()
}

#[test]
fn matches_canonical_json_emitted_by_gw_core() {
    let manifest = run();
    assert_eq!(manifest.to_json().unwrap(), CORE_FIXTURE);
    assert_eq!(manifest.rng_algorithm(), "PCG64/SeedSequence-v1");
    assert_eq!(manifest.rng_seed(), 73);
    let mut reordered: Value = serde_json::from_str(CORE_FIXTURE).unwrap();
    reordered["chunks"].as_array_mut().unwrap().reverse();
    let parsed =
        RunManifest::from_json(&serde_json::to_string_pretty(&reordered).unwrap()).unwrap();
    assert_eq!(manifest, parsed);
    assert_eq!(parsed.to_json().unwrap(), CORE_FIXTURE);
}

#[test]
fn rejects_missing_duplicated_and_overlapping_partitions() {
    let fixture: Value = serde_json::from_str(CORE_FIXTURE).unwrap();
    for case in [
        "missing middle",
        "missing tail",
        "duplicate range",
        "overlap",
        "duplicate stream",
    ] {
        let mut candidate = fixture.clone();
        let chunks = candidate["chunks"].as_array_mut().unwrap();
        match case {
            "missing middle" => {
                chunks.remove(1);
            }
            "missing tail" => {
                chunks.pop();
            }
            "duplicate range" => chunks.push(chunks[0].clone()),
            "overlap" => chunks[1]["start"] = json!(1),
            "duplicate stream" => chunks[1]["stream_id"] = chunks[0]["stream_id"].clone(),
            _ => unreachable!(),
        }
        let error = RunManifest::from_json(&candidate.to_string()).unwrap_err();
        assert!(error.to_string().contains("partition"), "{case}: {error}");
    }
}

#[test]
fn rejects_unknown_or_ambiguous_provenance_fields() {
    let changes = [
        ("\"schema_version\":1", "\"schema_version\":2"),
        ("\"schema_version\":1", "\"schema_version\":true"),
        (
            "\"schema_version\":1",
            "\"schema_version\":1,\"schema_version\":1",
        ),
        ("\"start\":0", "\"start\":0,\"start\":1"),
        (
            "\"synthetic-spectrum\":\"1\"",
            "\"synthetic-spectrum\":\"1\",\"synthetic-spectrum\":\"2\"",
        ),
        ("\"rng_seed\":73", "\"rng_seed\":9007199254740992"),
        ("\"rng_seed\":73", "\"rng_seed\":73,\"extra\":0"),
        ("\"precision\":\"binary64\"", "\"precision\":\"unknown\""),
    ];
    for (before, after) in changes {
        let candidate = CORE_FIXTURE.replace(before, after);
        assert_ne!(candidate, CORE_FIXTURE);
        assert!(RunManifest::from_json(&candidate).is_err(), "{after}");
    }
}

fn synthetic_block(
    run: &RunManifest,
    chunk: &ChunkManifest,
    output: &mut fs::File,
) -> io::Result<()> {
    for index in chunk.start..chunk.stop {
        writeln!(
            output,
            "{}:{}:{}:{index}",
            run.rng_algorithm(),
            run.rng_seed(),
            chunk.stream_id
        )?;
    }
    Ok(())
}

#[test]
fn restarts_only_failed_block_with_identical_range_seed_and_stream() {
    let checkpoint = tempfile::tempdir().unwrap();
    let store = CheckpointStore::open(checkpoint.path(), run()).unwrap();
    assert_eq!(
        store.run_chunk(4, synthetic_block).unwrap(),
        ChunkOutcome::Committed
    );
    let complete = store.completed_artifact(4).unwrap().unwrap();
    let previous = fs::read(&complete).unwrap();
    let failure = store
        .run_chunk(8, |manifest, chunk, output| {
            assert_eq!(
                (
                    manifest.rng_seed(),
                    chunk.start,
                    chunk.stop,
                    chunk.stream_id
                ),
                (73, 2, 4, 8)
            );
            output.write_all(b"partial output")?;
            Err(io::Error::other("simulated interruption"))
        })
        .unwrap_err();
    assert_eq!(failure.to_string(), "simulated interruption");
    assert!(store.completed_artifact(8).unwrap().is_none());
    drop(store);

    let resumed = CheckpointStore::open(checkpoint.path(), run()).unwrap();
    assert_eq!(
        resumed
            .run_chunk(4, |_, _, _| panic!("completed block reran"))
            .unwrap(),
        ChunkOutcome::AlreadyCommitted,
    );
    assert_eq!(fs::read(complete).unwrap(), previous);
    assert!(resumed.completed_artifact(9).unwrap().is_none());
    assert_eq!(
        resumed.run_chunk(8, synthetic_block).unwrap(),
        ChunkOutcome::Committed
    );

    let fresh_directory = tempfile::tempdir().unwrap();
    let fresh = CheckpointStore::open(fresh_directory.path(), run()).unwrap();
    fresh.run_chunk(8, synthetic_block).unwrap();
    let output =
        |store: &CheckpointStore| fs::read(store.completed_artifact(8).unwrap().unwrap()).unwrap();
    assert_eq!(output(&fresh), output(&resumed));
    assert_eq!(
        output(&resumed),
        b"PCG64/SeedSequence-v1:73:8:2\nPCG64/SeedSequence-v1:73:8:3\n"
    );
}

#[test]
fn rejects_incompatible_run_unknown_block_and_non_file_result() {
    let directory = tempfile::tempdir().unwrap();
    let store = CheckpointStore::open(directory.path(), run()).unwrap();
    let other = RunManifest::from_json(&CORE_FIXTURE.replace("\"rng_seed\":73", "\"rng_seed\":74"))
        .unwrap();
    assert!(matches!(
        CheckpointStore::open(directory.path(), other),
        Err(error) if error.kind() == ErrorKind::InvalidData
    ));
    assert_eq!(
        store.run_chunk(10, synthetic_block).unwrap_err().kind(),
        ErrorKind::InvalidInput
    );
    fs::create_dir(directory.path().join("chunk-4.bin")).unwrap();
    assert_eq!(
        store.run_chunk(4, synthetic_block).unwrap_err().kind(),
        ErrorKind::InvalidData
    );
}

#[test]
fn competing_attempts_commit_at_most_one_complete_artifact() {
    let directory = tempfile::tempdir().unwrap();
    let store = Arc::new(CheckpointStore::open(directory.path(), run()).unwrap());
    let barrier = Arc::new(Barrier::new(2));
    let handles = [b"first".as_slice(), b"second".as_slice()].map(|bytes| {
        let store = Arc::clone(&store);
        let barrier = Arc::clone(&barrier);
        thread::spawn(move || {
            let outcome = store
                .run_chunk(4, |_, _, output| {
                    output.write_all(bytes)?;
                    barrier.wait();
                    Ok(())
                })
                .unwrap();
            (outcome, bytes)
        })
    });
    let results = handles.map(|handle| handle.join().unwrap());
    let winner = results
        .iter()
        .find(|(outcome, _)| *outcome == ChunkOutcome::Committed)
        .unwrap()
        .1;
    assert_eq!(
        results
            .iter()
            .filter(|(outcome, _)| *outcome == ChunkOutcome::Committed)
            .count(),
        1
    );
    let committed = store.completed_artifact(4).unwrap().unwrap();
    assert_eq!(fs::read(committed).unwrap(), winner);
}

#[test]
fn does_not_adopt_an_artifact_without_a_run_manifest() {
    let directory = tempfile::tempdir().unwrap();
    let detached = directory.path().join("chunk-4.bin");
    fs::write(&detached, b"detached output").unwrap();
    assert!(matches!(
        CheckpointStore::open(directory.path(), run()),
        Err(error) if error.kind() == ErrorKind::InvalidData
    ));
    assert!(!directory.path().join("run-manifest.json").exists());
    assert_eq!(fs::read(detached).unwrap(), b"detached output");
}
