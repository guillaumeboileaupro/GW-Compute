// SPDX-License-Identifier: GPL-3.0-only
//! Reader for the GW-Core run manifest schema v1.

use serde::de::{Error as _, MapAccess, Visitor};
use serde::{Deserialize, Deserializer, Serialize};
use std::collections::{BTreeMap, BTreeSet};

const MAX_JSON_INTEGER: u64 = (1 << 53) - 1;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ChunkManifest {
    pub start: u64,
    pub stop: u64,
    pub stream_id: u64,
}

/// Immutable, validated provenance and partition metadata from GW-Core.
#[derive(Debug, PartialEq, Eq)]
pub struct RunManifest(WireManifest);

// The wire field order matches GW-Core canonical JSON object ordering.
#[derive(Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct WireManifest {
    axis: String,
    chunks: Vec<ChunkManifest>,
    config_sha256: String,
    #[serde(deserialize_with = "unique_string_map")]
    dependency_versions: BTreeMap<String, String>,
    #[serde(deserialize_with = "unique_string_map")]
    input_sha256: BTreeMap<String, String>,
    item_count: u64,
    #[serde(deserialize_with = "unique_string_map")]
    model_versions: BTreeMap<String, String>,
    precision: String,
    rng_algorithm: String,
    rng_seed: u64,
    schema_version: u64,
}

impl RunManifest {
    /// Parse through the wire representation and validate the run before use.
    pub fn from_json(json: &str) -> Result<Self, serde_json::Error> {
        let mut manifest: WireManifest = serde_json::from_str(json)?;
        manifest.chunks.sort_unstable_by_key(|chunk| chunk.start);
        manifest.validate().map_err(serde_json::Error::custom)?;
        Ok(Self(manifest))
    }

    pub fn to_json(&self) -> Result<String, serde_json::Error> {
        serde_json::to_string(&self.0)
    }

    pub fn chunks(&self) -> &[ChunkManifest] {
        &self.0.chunks
    }

    pub fn rng_algorithm(&self) -> &str {
        &self.0.rng_algorithm
    }

    pub fn rng_seed(&self) -> u64 {
        self.0.rng_seed
    }
}

impl WireManifest {
    fn validate(&self) -> Result<(), &'static str> {
        if self.schema_version != 1 {
            return Err("unsupported GW-Core manifest schema version");
        }
        if !label(&self.axis) || self.item_count == 0 || self.item_count > MAX_JSON_INTEGER {
            return Err("invalid axis or item count");
        }
        if !sha256(&self.config_sha256)
            || self
                .input_sha256
                .iter()
                .any(|(key, value)| !label(key) || !sha256(value))
        {
            return Err("invalid artifact or configuration SHA-256");
        }
        if self.model_versions.is_empty()
            || self
                .model_versions
                .iter()
                .chain(&self.dependency_versions)
                .any(|(key, value)| !label(key) || !label(value))
        {
            return Err("invalid model or dependency version");
        }
        if !matches!(self.precision.as_str(), "binary32" | "binary64")
            || !label(&self.rng_algorithm)
            || self.rng_seed > MAX_JSON_INTEGER
        {
            return Err("invalid precision or RNG metadata");
        }

        let mut next = 0;
        let mut streams = BTreeSet::new();
        for chunk in &self.chunks {
            if chunk.start != next {
                return Err("missing, duplicate or overlapping partition range");
            }
            if chunk.stop <= chunk.start || chunk.stop > self.item_count {
                return Err("invalid partition bounds");
            }
            if chunk.stream_id > MAX_JSON_INTEGER || !streams.insert(chunk.stream_id) {
                return Err("invalid or duplicate partition stream ID");
            }
            next = chunk.stop;
        }
        if next != self.item_count {
            return Err("partitions must cover the declared axis exactly");
        }
        Ok(())
    }
}

fn label(value: &str) -> bool {
    !value.is_empty() && value.trim() == value && value.bytes().all(|b| (b' '..=b'~').contains(&b))
}

fn sha256(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

fn unique_string_map<'de, D>(deserializer: D) -> Result<BTreeMap<String, String>, D::Error>
where
    D: Deserializer<'de>,
{
    struct UniqueMap;

    impl<'de> Visitor<'de> for UniqueMap {
        type Value = BTreeMap<String, String>;

        fn expecting(&self, formatter: &mut std::fmt::Formatter) -> std::fmt::Result {
            formatter.write_str("an object with unique string keys and string values")
        }

        fn visit_map<A: MapAccess<'de>>(self, mut access: A) -> Result<Self::Value, A::Error> {
            let mut entries = BTreeMap::new();
            while let Some((key, value)) = access.next_entry()? {
                if entries.insert(key, value).is_some() {
                    return Err(A::Error::custom("duplicate provenance map key"));
                }
            }
            Ok(entries)
        }
    }

    deserializer.deserialize_map(UniqueMap)
}
