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
use std::time::Duration;

use tidb_gocontext::Context;
use tidb_kv::kv_storage::{Storage, Transaction};
use tidb_kv::{OptionKey, TxnOptionValue};
use tidb_meta::value;
use tidb_terror::MysqlError;

use crate::AllocatorRuntimeStats;

/// One attempt's transaction.
pub(crate) struct CounterTxn {
    transaction: Option<Box<dyn Transaction>>,
    timeout: Duration,
    source: tidb_kv::RequestSource,
    written: bool,
}

impl CounterTxn {
    fn call(&self) -> Context {
        Context::with_timeout(&Context::background(), self.timeout).0
    }

    fn transaction(&mut self) -> Result<&mut Box<dyn Transaction>, MysqlError> {
        self.transaction.as_mut().ok_or_else(|| MysqlError::from_terror(&tidb_kv::kv_errors::ERR_INVALID_TXN))
    }

    /// The counter under the encoded `key`; a missing one is zero. The meta
    /// structure reads under `context.TODO()`, so without the caller's span.
    pub(crate) fn get_counter(&mut self, key: &[u8]) -> Result<i64, MysqlError> {
        let call = self.call();
        let _untraced = tidb_tracing::with_thread_span(None);
        match self.transaction()?.get(key, &call).map_err(|error| MysqlError::of_cause(&*error))? {
            None => Ok(0),
            Some(bytes) => value::parse_int_value(&bytes).map_err(|error| MysqlError::of_cause(&error)),
        }
    }

    /// Stores the counter under the encoded `key`.
    pub(crate) fn set_counter(&mut self, key: &[u8], value: i64) -> Result<(), MysqlError> {
        self.transaction()?
            .set(key.to_vec(), value::encode_int_value(value))
            .map_err(|error| MysqlError::of_cause(&*error))?;
        self.written = true;
        Ok(())
    }
}

impl tidb_kv::TxnResourceGroup for CounterTxn {
    fn set_resource_group_name(&mut self, _name: &str) {}
}

impl tidb_kv::NewTxnTransaction for CounterTxn {
    type Error = MysqlError;

    fn start_ts(&self) -> u64 {
        self.transaction.as_ref().map_or(0, |transaction| transaction.start_ts())
    }

    fn set_option(&mut self, option: OptionKey, value: TxnOptionValue) {
        self.source.set_option(option, value);
        if let Some(transaction) = &mut self.transaction {
            transaction.set_request_source(&self.source);
        }
    }

    fn rollback(&mut self) -> Result<(), MysqlError> {
        match self.transaction.take() {
            Some(transaction) => transaction.rollback().map_err(|error| MysqlError::of_cause(&*error)),
            None => Ok(()),
        }
    }

    /// Go commits an empty memory buffer without a request.
    fn commit(&mut self) -> Result<(), MysqlError> {
        if !self.written {
            return self.rollback();
        }
        let call = self.call();
        match self.transaction.take() {
            Some(transaction) => {
                transaction.commit(&call).map(drop).map_err(|error| MysqlError::of_cause(&*error))
            }
            None => Err(MysqlError::from_terror(&tidb_kv::kv_errors::ERR_INVALID_TXN)),
        }
    }
}

/// The store the attempts begin on.
struct CounterTxnStorage<'a> {
    opener: &'a dyn Storage,
    timeout: Duration,
    stats: Option<&'a AllocatorRuntimeStats>,
    commit_details: Option<&'a tikv_client::util::SharedCommitDetails>,
}

impl tidb_kv::NewTxnStorage for CounterTxnStorage<'_> {
    type Transaction = CounterTxn;

    fn keyspace_id(&self) -> u32 { self.opener.keyspace_id() }
    type Error = MysqlError;

    /// Go `store.Begin()`, which knows no context, so no caller's span.
    fn begin(&mut self) -> Result<CounterTxn, MysqlError> {
        let _untraced = tidb_tracing::with_thread_span(None);
        let mut transaction = self.opener.begin().map_err(|error| MysqlError::of_cause(&*error))?;
        // Go `meta.NewMutator(txn)`.
        transaction.set_write_level(tidb_kv::TxnWriteLevel::META_MUTATOR);
        if let Some(stats) = self.stats {
            transaction.set_snapshot_runtime_stats(stats.snapshot_handle());
        }
        if let Some(slot) = self.commit_details {
            transaction.set_commit_details(std::sync::Arc::clone(slot));
        }
        Ok(CounterTxn {
            transaction: Some(transaction),
            timeout: self.timeout,
            source: tidb_kv::RequestSource::default(),
            written: false,
        })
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
    opener: &dyn Storage,
    timeout: Duration,
    stats: Option<&AllocatorRuntimeStats>,
    mut f: impl FnMut(&mut CounterTxn) -> Result<T, MysqlError>,
) -> Result<T, MysqlError> {
    let commit_details = stats.map(|_| tikv_client::util::SharedCommitDetails::default());
    let context = tidb_kv::RunInNewTxnContext {
        request_source: Some(tidb_kv::RequestSource {
            internal: true,
            source_type: std::borrow::Cow::Borrowed(tidb_kv::INTERNAL_TXN_META),
            ..tidb_kv::RequestSource::default()
        }),
    };
    let mut storage = CounterTxnStorage { opener, timeout, stats, commit_details: commit_details.as_ref() };
    let mut answer = None;
    let result = tidb_kv::run_in_new_txn(&context, &mut storage, true, |txn| {
        answer = Some(f(txn)?);
        Ok(())
    });
    if let (Some(stats), Some(slot)) = (stats, &commit_details) {
        stats.merge_commit_detail(slot.lock().unwrap_or_else(PoisonError::into_inner).take().as_ref());
    }
    result.map(|()| answer.expect("a committed attempt ran its function"))
}
