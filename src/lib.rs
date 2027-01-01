// SPDX-License-Identifier: GPL-3.0-only
pub mod checkpoint;
pub mod controller;
pub mod run_manifest;
pub mod scheduler;

use std::num::NonZeroU32;
use std::num::NonZeroU64;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JobResources {
    pub cpu_cores: NonZeroU32,
    pub memory_bytes: NonZeroU64,
    pub walltime_seconds: NonZeroU64,
    pub accelerator_count: u32,
}

impl JobResources {
    pub fn new(cpu_cores: u32, memory_bytes: u64, walltime_seconds: u64, accelerator_count: u32) -> Result<Self, &'static str> {
        Ok(Self {
            cpu_cores: NonZeroU32::new(cpu_cores).ok_or("cpu_cores must be positive")?,
            memory_bytes: NonZeroU64::new(memory_bytes).ok_or("memory_bytes must be positive")?,
            walltime_seconds: NonZeroU64::new(walltime_seconds).ok_or("walltime_seconds must be positive")?,
            accelerator_count,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn valid_cpu_job() {
        let resources = JobResources::new(4, 1_000_000, 3600, 0).unwrap();
        assert_eq!(resources.cpu_cores.get(), 4);
        assert_eq!(resources.accelerator_count, 0);
    }

    #[test]
    fn reject_invalid_resources() {
        assert!(JobResources::new(0, 1024, 60, 0).is_err());
        assert!(JobResources::new(1, 0, 60, 0).is_err());
        assert!(JobResources::new(1, 1024, 0, 0).is_err());
    }
}
