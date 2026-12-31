// SPDX-License-Identifier: GPL-3.0-only
//! Local, manifest-bound checkpoint storage for completed partitions.

use crate::run_manifest::{ChunkManifest, RunManifest};
use std::fs::{self, File};
use std::io::{self, ErrorKind, Write};
use std::path::{Path, PathBuf};
use tempfile::NamedTempFile;

#[derive(Debug, PartialEq, Eq)]
pub enum ChunkOutcome {
    Committed,
    AlreadyCommitted,
}

/// A local output directory bound to a single GW-Core run manifest.
pub struct CheckpointStore {
    root: PathBuf,
    manifest: RunManifest,
}

impl CheckpointStore {
    /// Bind an empty directory or reopen one bound to the same canonical manifest.
    pub fn open(root: impl AsRef<Path>, manifest: RunManifest) -> io::Result<Self> {
        let root = root.as_ref().to_path_buf();
        let canonical = manifest.to_json().map_err(io::Error::other)?;
        fs::create_dir_all(&root)?;
        let root = root.canonicalize()?;
        let path = root.join("run-manifest.json");
        if !regular_file_exists(&path)? {
            for entry in fs::read_dir(&root)? {
                let name = entry?.file_name();
                let name = name.to_string_lossy();
                if name.starts_with("chunk-")
                    && name.ends_with(".bin")
                    && !regular_file_exists(&path)?
                {
                    return Err(io::Error::new(
                        ErrorKind::InvalidData,
                        "chunk artifacts have no run manifest",
                    ));
                }
            }
            let mut pending = NamedTempFile::new_in(&root)?;
            pending.write_all(canonical.as_bytes())?;
            commit_file(pending, &path, &root)?;
        }
        if fs::read(&path)? != canonical.as_bytes() {
            return Err(io::Error::new(
                ErrorKind::InvalidData,
                "checkpoint manifest differs from run",
            ));
        }
        Ok(Self { root, manifest })
    }

    /// Return the path of a committed result, if present.
    pub fn completed_artifact(&self, stream_id: u64) -> io::Result<Option<PathBuf>> {
        self.chunk(stream_id)?;
        let path = self.artifact_path(stream_id);
        Ok(regular_file_exists(&path)?.then_some(path))
    }

    /// Run one chunk and save its output after successful completion.
    ///
    /// The callback owns scientific execution and receives the original range
    /// and RNG metadata on every attempt. It can write output incrementally.
    pub fn run_chunk(
        &self,
        stream_id: u64,
        execute: impl FnOnce(&RunManifest, &ChunkManifest, &mut File) -> io::Result<()>,
    ) -> io::Result<ChunkOutcome> {
        let chunk = self.chunk(stream_id)?;
        let path = self.artifact_path(stream_id);
        if regular_file_exists(&path)? {
            return Ok(ChunkOutcome::AlreadyCommitted);
        }

        let mut pending = NamedTempFile::new_in(&self.root)?;
        execute(&self.manifest, chunk, pending.as_file_mut())?;
        if commit_file(pending, &path, &self.root)? {
            Ok(ChunkOutcome::Committed)
        } else {
            Ok(ChunkOutcome::AlreadyCommitted)
        }
    }

    fn chunk(&self, stream_id: u64) -> io::Result<&ChunkManifest> {
        self.manifest
            .chunks()
            .iter()
            .find(|chunk| chunk.stream_id == stream_id)
            .ok_or_else(|| io::Error::new(ErrorKind::InvalidInput, "unknown chunk stream ID"))
    }

    fn artifact_path(&self, stream_id: u64) -> PathBuf {
        self.root.join(format!("chunk-{stream_id}.bin"))
    }
}

fn regular_file_exists(path: &Path) -> io::Result<bool> {
    match fs::symlink_metadata(path) {
        Ok(metadata) if metadata.is_file() => Ok(true),
        Ok(_) => Err(io::Error::new(
            ErrorKind::InvalidData,
            "checkpoint path must be a regular file",
        )),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error),
    }
}

fn commit_file(pending: NamedTempFile, destination: &Path, root: &Path) -> io::Result<bool> {
    pending.as_file().sync_all()?;
    match pending.persist_noclobber(destination) {
        Ok(_) => {
            File::open(root)?.sync_all()?;
            Ok(true)
        }
        Err(error) if error.error.kind() == ErrorKind::AlreadyExists => {
            if regular_file_exists(destination)? {
                Ok(false)
            } else {
                Err(error.error)
            }
        }
        Err(error) => Err(error.error),
    }
}
