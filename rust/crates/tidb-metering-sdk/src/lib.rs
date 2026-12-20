// Copyright 2026 PingCAP, Inc. Licensed under Apache-2.0.
//! Go `github.com/pingcap/metering_sdk`, pinned by the repository's go.mod.

// Every test binary runs on jemalloc, as the server binary does.
#[cfg(test)]
use tidb_jemalloc as _;

pub mod config;
pub mod storage;
pub mod writer;

/// Go `common.MeteringData`.
#[derive(Clone, Debug, Default)]
pub struct MeteringData {
    /// Go `SelfID`.
    pub self_id: String,
    /// Go `Timestamp`.
    pub timestamp: i64,
    /// Go `Category`.
    pub category: String,
    /// Go `SharedPoolID`.
    pub shared_pool_id: String,
    /// Go `Data`.
    pub data: Vec<std::collections::BTreeMap<String, serde_json::Value>>,
}
