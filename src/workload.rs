// SPDX-License-Identifier: GPL-3.0-only
//! Deterministic partitioning of a seeded workload into independent tasks.
use crate::JobResources;
use std::num::{NonZeroU32, NonZeroU64};

const GOLDEN: u64 = 0x9e37_79b9_7f4a_7c15;

/// SplitMix64 output function: a bijection on 64-bit integers.
pub fn mix64(mut z: u64) -> u64 {
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^ (z >> 31)
}

/// SplitMix64 generator. Each task owns one, started from its task seed.
#[derive(Debug, Clone)]
pub struct SplitMix64(u64);

impl SplitMix64 {
    pub fn new(seed: u64) -> Self {
        Self(seed)
    }

    pub fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(GOLDEN);
        mix64(self.0)
    }
}

/// Half-open item range with its own seed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Task {
    pub index: u32,
    pub start: u64,
    pub end: u64,
    pub seed: u64,
}

/// Immutable description of a workload. `resources` are requested per task.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Workload {
    items: NonZeroU64,
    partitions: NonZeroU32,
    seed: u64,
    resources: JobResources,
}

impl Workload {
    pub fn new(items: u64, partitions: u32, seed: u64, resources: JobResources) -> Result<Self, &'static str> {
        let items = NonZeroU64::new(items).ok_or("items must be positive")?;
        let partitions = NonZeroU32::new(partitions).ok_or("partitions must be positive")?;
        if u64::from(partitions.get()) > items.get() {
            return Err("partitions must not exceed items");
        }
        Ok(Self { items, partitions, seed, resources })
    }

    pub fn items(&self) -> u64 {
        self.items.get()
    }

    pub fn partitions(&self) -> u32 {
        self.partitions.get()
    }

    pub fn seed(&self) -> u64 {
        self.seed
    }

    pub fn resources(&self) -> &JobResources {
        &self.resources
    }

    /// Contiguous ranges whose sizes differ by at most one item. Task seeds
    /// are distinct because `mix64` is a bijection.
    pub fn tasks(&self) -> impl Iterator<Item = Task> + '_ {
        let count = u64::from(self.partitions.get());
        let (size, extra) = (self.items.get() / count, self.items.get() % count);
        (0..self.partitions.get()).map(move |index| {
            let i = u64::from(index);
            let start = i * size + i.min(extra);
            Task {
                index,
                start,
                end: start + size + u64::from(i < extra),
                seed: mix64(mix64(self.seed).wrapping_add(i)),
            }
        })
    }
}

/// Execution targets. Only adapters present in this build are available.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Adapter {
    Local,
    Slurm,
    HtCondor,
}

impl Adapter {
    pub const ALL: [Self; 3] = [Self::Local, Self::Slurm, Self::HtCondor];

    pub fn name(self) -> &'static str {
        match self {
            Self::Local => "local",
            Self::Slurm => "slurm",
            Self::HtCondor => "htcondor",
        }
    }

    pub fn available(self) -> bool {
        matches!(self, Self::Local)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;

    fn resources() -> JobResources {
        JobResources::new(1, 1 << 20, 60, 0).unwrap()
    }

    #[test]
    fn tasks_cover_all_items_once_with_distinct_seeds() {
        for (items, partitions) in [(1, 1), (10, 3), (10, 10), (1001, 7), (u64::MAX, 5)] {
            let workload = Workload::new(items, partitions, 42, resources()).unwrap();
            let tasks: Vec<_> = workload.tasks().collect();
            assert_eq!((tasks[0].start, tasks.last().unwrap().end), (0, items));
            assert!(tasks.windows(2).all(|w| w[0].end == w[1].start));
            let sizes: Vec<_> = tasks.iter().map(|t| t.end - t.start).collect();
            assert!(sizes.iter().max().unwrap() - sizes.iter().min().unwrap() <= 1);
            let seeds: HashSet<_> = tasks.iter().map(|t| t.seed).collect();
            assert_eq!(seeds.len(), tasks.len());
        }
    }

    #[test]
    fn published_splitmix64_values() {
        // Reference sequence for seed 1234567.
        let mut rng = SplitMix64::new(1234567);
        assert_eq!(rng.next_u64(), 6457827717110365317);
        assert_eq!(rng.next_u64(), 3203168211198807973);
    }

    #[test]
    fn invalid_workloads_and_adapters() {
        assert!(Workload::new(0, 1, 0, resources()).is_err());
        assert!(Workload::new(1, 0, 0, resources()).is_err());
        assert!(Workload::new(2, 3, 0, resources()).is_err());
        assert_eq!(Adapter::ALL.iter().filter(|a| a.available()).count(), 1);
    }
}
