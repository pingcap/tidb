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

//! Go `kv.RunInNewTxn` over a counter's metadata keys, as `pkg/meta/autoid`
//! calls it.

use std::sync::PoisonError;

use tidb_gocontext::Context;
use tidb_kv::kv_storage::{Storage, Transaction};
use tidb_meta::value;
use tidb_terror::MysqlError;

use crate::AllocatorRuntimeStats;

/// The counters of one attempt's transaction.
pub(crate) struct CounterTxn<'a>(&'a mut dyn Transaction);

impl CounterTxn<'_> {
    /// The counter under the encoded `key`; a missing one is zero. The meta
    /// structure reads under `context.TODO()`, so without the caller's span.
    pub(crate) fn get_counter(&mut self, key: &[u8]) -> Result<i64, MysqlError> {
        let _untraced = tidb_tracing::with_thread_span(None);
        match self.0.get(key, &Context::background()).map_err(|error| MysqlError::of_cause(&*error))? {
            None => Ok(0),
            Some(bytes) => value::parse_int_value(&bytes).map_err(|error| MysqlError::of_cause(&error)),
        }
    }

    /// Stores the counter under the encoded `key`.
    pub(crate) fn set_counter(&mut self, key: &[u8], value: i64) -> Result<(), MysqlError> {
        self.0.set(key.to_vec(), value::encode_int_value(value)).map_err(|error| MysqlError::of_cause(&*error))
    }
}

/// Runs `f` under [`tidb_kv::run_in_new_txn`], retryable and as an internal
/// `kv.InternalTxnMeta` source.
///
/// `stats` are Go's `AllocatorRuntimeStats` from `ctx`
/// (`getAllocatorStatsFromCtx`): each attempt's snapshot collects into them
/// and the last commit's details merge into them at the end.
///
/// # Errors
///
/// `f`'s or the store's, as Go returns it.
pub(crate) fn run_counter_txn<T>(
    store: &dyn Storage,
    stats: Option<&AllocatorRuntimeStats>,
    mut f: impl FnMut(&mut CounterTxn<'_>) -> Result<T, MysqlError>,
) -> Result<T, MysqlError> {
    let commit_details = stats.map(|_| tikv_client::util::SharedCommitDetails::default());
    let ctx = tidb_kv::with_internal_source_type(&Context::background(), tidb_kv::INTERNAL_TXN_META);
    let mut answer = None;
    let result = tidb_kv::run_in_new_txn(&ctx, store, true, |_, txn| {
        // Go `meta.NewMutator(txn)`.
        txn.set_write_level(tidb_kv::TxnWriteLevel::META_MUTATOR);
        if let Some(stats) = stats {
            txn.set_snapshot_runtime_stats(stats.snapshot_handle());
        }
        if let Some(slot) = &commit_details {
            txn.set_commit_details(std::sync::Arc::clone(slot));
        }
        answer = Some(f(&mut CounterTxn(txn))?);
        Ok(())
    });
    if let (Some(stats), Some(slot)) = (stats, &commit_details) {
        stats.merge_commit_detail(slot.lock().unwrap_or_else(PoisonError::into_inner).take().as_ref());
    }
    result.map_err(|error| MysqlError::of_cause(&*error))?;
    Ok(answer.expect("a committed attempt ran its function"))
}
