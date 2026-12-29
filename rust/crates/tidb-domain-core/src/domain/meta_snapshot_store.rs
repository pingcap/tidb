// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! `meta.IterAllTables`' `kv.Storage` over the cluster.

use tidb_kv::cluster_storage::ClusterSnapshot;
use tidb_kv::{storage::StorageError, Key};
use tidb_meta::transaction::{MetaSnapshot, MetaSnapshotStore, MetaTransaction};
use tidb_meta::MetaError;
use tidb_structure::transaction::{RawRangeVisitor, RawTransaction};

use crate::cluster_transactions::ClusterTransactions;

/// client-go's `defaultScanBatchSize`.
const SCAN_BATCH_SIZE: usize = 256;

pub(super) struct ClusterMetaSnapshotStore<'a>(pub(super) &'a dyn ClusterTransactions);

/// Go's `GetSnapshot` cannot fail, so a snapshot that did not open reports it
/// at its first read.
pub(super) struct ClusterMetaSnapshot {
    snapshot: Result<Box<dyn ClusterSnapshot>, MetaError>,
    start_ts: u64,
}

impl MetaSnapshotStore for ClusterMetaSnapshotStore<'_> {
    type Snapshot = ClusterMetaSnapshot;

    fn snapshot(&self, start_ts: u64) -> ClusterMetaSnapshot {
        ClusterMetaSnapshot {
            snapshot: self.0.open_snapshot_at(start_ts, "default").map_err(MetaError::Storage),
            start_ts,
        }
    }
}

impl ClusterMetaSnapshot {
    fn opened(&self) -> Result<&dyn ClusterSnapshot, MetaError> {
        self.snapshot.as_deref().map_err(Clone::clone)
    }
}

impl MetaSnapshot for ClusterMetaSnapshot {
    fn mark_internal_meta_request(&mut self) {
        if let Ok(snapshot) = &self.snapshot {
            snapshot.set_request_source(&tidb_kv::RequestSource {
                internal: true,
                source_type: std::borrow::Cow::Borrowed(tidb_kv::INTERNAL_TXN_META),
                ..tidb_kv::RequestSource::default()
            });
        }
    }
}

impl MetaTransaction for ClusterMetaSnapshot {
    fn start_ts(&self) -> u64 {
        self.start_ts
    }

    /// A snapshot has no transaction options.
    fn configure_meta_mutator(&mut self) {}
}

fn storage(error: StorageError) -> MetaError {
    MetaError::Storage(error.to_string())
}

fn read_only() -> MetaError {
    MetaError::Storage("a snapshot is read-only".to_owned())
}

impl RawTransaction for ClusterMetaSnapshot {
    type Error = MetaError;

    fn get(&mut self, key: &[u8]) -> Result<Option<Vec<u8>>, MetaError> {
        self.opened()?.get(&Key::from(key.to_vec())).map_err(storage)
    }

    fn set(&mut self, _key: Vec<u8>, _value: Vec<u8>) -> Result<(), MetaError> {
        Err(read_only())
    }

    fn delete(&mut self, _key: &[u8]) -> Result<(), MetaError> {
        Err(read_only())
    }

    fn scan_prefix(&mut self, prefix: &[u8]) -> Result<Vec<(Vec<u8>, Vec<u8>)>, MetaError> {
        let end = Vec::from(Key::from(prefix.to_vec()).prefix_next());
        let mut pairs = Vec::new();
        self.iterate_range(prefix, &end, &mut |key, value| {
            pairs.push((key.to_vec(), value.to_vec()));
            Ok(())
        })?;
        Ok(pairs)
    }

    /// A batch at a time, as client-go's scanner reads.
    fn iterate_range(
        &mut self,
        start: &[u8],
        end: &[u8],
        visit: &mut RawRangeVisitor<'_, MetaError>,
    ) -> Result<(), MetaError> {
        let snapshot = self.opened()?;
        let (mut start, end) = (Key::from(start.to_vec()), Key::from(end.to_vec()));
        loop {
            let batch = snapshot.scan(&start, &end, Some(SCAN_BATCH_SIZE)).map_err(storage)?;
            for (key, value) in &batch {
                visit(key.as_ref(), value.as_ref())?;
            }
            match batch.last() {
                Some((last, _)) if batch.len() == SCAN_BATCH_SIZE => {
                    let mut next = last.to_vec();
                    next.push(0);
                    start = Key::from(next);
                }
                _ => return Ok(()),
            }
        }
    }
}
