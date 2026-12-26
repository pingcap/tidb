// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! A store whose commits answer from a script: what Go `kv.RunInNewTxn`
//! retries (`kv.IsTxnRetryableError`) and what it returns.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use tidb_goruntime::sync::Mutex;

use tidb_kv::kv_storage::{SnapshotScanRegion, Storage, Transaction};
use tidb_kv::transaction::BufferMutation;

type CommitError = Box<dyn std::error::Error + Send + Sync>;

/// Every counter reads as missing; each commit answers the next scripted
/// result.
pub(crate) struct ScriptedStore {
    commits: Mutex<VecDeque<Result<(), CommitError>>>,
    begun: AtomicUsize,
}

impl ScriptedStore {
    pub(crate) fn new(commits: impl IntoIterator<Item = Result<(), CommitError>>) -> Arc<Self> {
        Arc::new(Self { commits: Mutex::new(commits.into_iter().collect()), begun: AtomicUsize::new(0) })
    }

    pub(crate) fn storage(self: &Arc<Self>) -> Arc<dyn Storage> {
        Arc::new(Handle(Arc::clone(self)))
    }

    /// Transactions begun so far: one per `RunInNewTxn` attempt.
    pub(crate) fn begun(&self) -> usize {
        self.begun.load(Ordering::SeqCst)
    }
}

/// Go `newWriteConflictError`'s `ErrWriteConflict`: retryable.
pub(crate) fn write_conflict() -> Result<(), CommitError> {
    Err(Box::new(tidb_kv::ERR_WRITE_CONFLICT.gen_with_stack("Write conflict, scripted [try again later]".to_owned())))
}

/// An error `kv.IsTxnRetryableError` refuses.
pub(crate) fn not_retryable() -> Result<(), CommitError> {
    Err(Box::new(std::io::Error::other("scripted failure")))
}

struct Handle(Arc<ScriptedStore>);

impl Storage for Handle {
    fn begin(&self) -> Result<Box<dyn Transaction>, tidb_kv::Error> {
        let ts = self.0.begun.fetch_add(1, Ordering::SeqCst) as u64 + 1;
        Ok(Box::new(Txn { store: Arc::clone(&self.0), start_ts: ts }))
    }
    fn begin_read_only(&self) -> Result<Box<dyn Transaction>, tidb_kv::Error> {
        self.begin()
    }
    fn begin_read_only_at(&self, start_ts: u64) -> Result<Box<dyn Transaction>, tidb_kv::Error> {
        Ok(Box::new(Txn { store: Arc::clone(&self.0), start_ts }))
    }
}

struct Txn {
    store: Arc<ScriptedStore>,
    start_ts: u64,
}

fn unsupported() -> tidb_kv::Error {
    "unsupported".into()
}

impl Transaction for Txn {
    fn start_ts(&self) -> u64 {
        self.start_ts
    }
    fn set_request_source(&mut self, _: &tidb_kv::RequestSource) {}
    fn set_write_level(&mut self, _: tidb_kv::TxnWriteLevel) {}
    fn set_snapshot_runtime_stats(&mut self, _: tidb_kv::SnapshotRuntimeStatsHandle) {}
    fn set_commit_details(&mut self, _: tikv_client::util::SharedCommitDetails) {}
    fn get(&mut self, _: &[u8], _: &tidb_gocontext::Context) -> Result<Option<Vec<u8>>, tidb_kv::Error> {
        Ok(None)
    }
    fn scan(
        &mut self,
        _: &[u8],
        _: &[u8],
        _: Option<usize>,
        _: &tidb_gocontext::Context,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, tidb_kv::Error> {
        Err(unsupported())
    }
    fn scan_regions(
        &mut self,
        _: &[u8],
        _: &[u8],
        _: &tidb_gocontext::Context,
    ) -> Result<Vec<SnapshotScanRegion>, tidb_kv::Error> {
        Err(unsupported())
    }
    fn stage(&mut self, _: BufferMutation) -> Result<(), CommitError> {
        Ok(())
    }
    fn commit(self: Box<Self>, _: &tidb_gocontext::Context) -> Result<u64, CommitError> {
        let next = self.store.commits.lock().unwrap().pop_front().expect("a scripted commit");
        next.map(|()| self.start_ts + 1)
    }
    fn rollback(self: Box<Self>) -> Result<(), tidb_kv::Error> {
        Err(unsupported())
    }
}
