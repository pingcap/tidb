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

//! Transaction activation options and the separate bootstrap storage defaults.

use crate::transaction::CommitProtocol;

use tidb_vardef::global_sysvar_initial::{
    global_system_variable_initial_value, GlobalSysvarEnvironment, ENABLE_1PC, ENABLE_ASYNC_COMMIT,
};
use tidb_vardef::tidb_vars::ON;

/// Go `SessionVars.KVVars`' kill half, which `txn.SetVars` hands every
/// backoffer of the transaction: `Killed` (`&SQLKiller.Signal`) and
/// `KillSignalHandler` (`&SQLKiller`), whose `HandleSignal` also probes the
/// client connection. client-go checks both before each attempt of an
/// interruptible request (`Backoffer.CheckKilled`).
#[derive(Clone)]
pub struct KvKillSignal {
    /// Go `KVVars.Killed`.
    pub killed: std::sync::Arc<std::sync::atomic::AtomicU32>,
    /// Go `KVVars.KillSignalHandler`.
    pub handler: std::sync::Arc<dyn tikv_client::kv::KillSignalHandler>,
}

impl PartialEq for KvKillSignal {
    fn eq(&self, other: &Self) -> bool {
        std::sync::Arc::ptr_eq(&self.killed, &other.killed)
    }
}

impl Eq for KvKillSignal {}

impl std::fmt::Debug for KvKillSignal {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("KvKillSignal")
            .field("killed", &self.killed)
            .finish_non_exhaustive()
    }
}

/// Options copied once when a SQL transaction becomes active (Go
/// `SetOptionsOnTxnActive`). The native client owns their commit-time meaning.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SessionTransactionOptions {
    /// Session permissions for native commit-protocol eligibility checks.
    pub commit_protocol: CommitProtocol,
    /// Session assertion checking level, fixed for this transaction.
    pub assertion_level: tidb_proto::KvrpcAssertionLevel,
    /// The session's statement ctx values: Go `SetOptionsOnTxnActive`'s
    /// `kv.ResourceGroupTagger`, and the statement ctx (with its `RUDetails`)
    /// every later call of the transaction is passed. `None` for a
    /// transaction no SQL session owns.
    pub kv_context: Option<tidb_kv::StatementKvContextCell>,
    /// The session's temporary tables, whose keys Go's
    /// `temporaryTableKVFilter` keeps out of the commit. `None` for a
    /// transaction no SQL session owns.
    pub temporary_tables: Option<TemporaryTableIds>,
    /// Go `SessionVars.TxnEntrySizeLimit` (`tidb_txn_entry_size_limit`): above
    /// 0 it overrides the configured one-entry size limit for this
    /// transaction (`LazyTxn` sets `kv.SizeLimits`).
    pub entry_size_limit: u64,
    /// Go `kv.GuaranteeLinearizability`: the async-commit / 1PC commit fetches
    /// a timestamp before prewrite; off, the transaction is causally
    /// consistent only (`KVTxn.SetCausalConsistency(true)`).
    pub guarantee_linearizability: bool,
    /// Go `newOracleFuture`'s `UseLowResolutionTSO`: the transaction's start
    /// timestamp is the oracle's cached one.
    pub low_resolution_tso: bool,
    /// Go `SessionVars.KVVars` (`txn.SetVars`): `tidb_backoff_lock_fast`
    /// and `tidb_backoff_weight`, which scale the client's backoffs.
    pub backoff_lock_fast: i32,
    /// Go `KVVars.BackOffWeight`.
    pub backoff_weight: i32,
    /// Go `KVVars.DisableTxnFile` (`!tidb_enable_txn_file`) and
    /// `KVVars.TxnFileMinMutationSize` (`tidb_txn_file_min_mutation_size`).
    pub disable_txn_file: bool,
    /// Go `KVVars.TxnFileMinMutationSize`.
    pub txn_file_min_mutation_size: u64,
    /// Go `SessionVars.KVVars`' kill half (`Killed`, `KillSignalHandler`).
    /// `None` for a transaction no SQL session owns.
    pub kill_signal: Option<KvKillSignal>,
    /// Go `kv.CommitTSUpperBoundCheck`, set by `SetOptionsBeforeCommit`: the
    /// write leases of the cached tables the transaction wrote.
    pub commit_ts_upper_bound_check: Option<CommitTsUpperBoundCheck>,
    /// Go `kv.RequestSourceInternal` / `kv.RequestSourceType` /
    /// `kv.ExplicitRequestSourceType` at activation (`SetTxnOption`,
    /// `prepareTxn`): the source every request of the transaction carries.
    /// `None` leaves the client's.
    pub request_source: Option<tidb_kv::RequestSource>,
    /// Go `SessionVars.DiskFullOpt`, set at activation (`isolation/base.go`),
    /// and the priority and disk-full option of a transaction no SQL session
    /// owns.
    pub write_level: tidb_kv::TxnWriteLevel,
    /// Go `kv.BackgroundGoroutineLifecycleHooks`, set at activation
    /// (`baseTxnContextProvider.ActivateTxn`): the session's commit wait
    /// group counts every background secondary-commit goroutine.
    pub background_goroutine_lifecycle_hooks: Option<BackgroundGoroutineLifecycleHooks>,
    /// Go `kv.CommitHook`, set at activation (`isolation/base.go`): client-go
    /// hands it the commit's `TxnInfo` JSON, success or failure.
    pub commit_hook: Option<CommitHook>,
}

pub use tikv_client::PrewriteEncounterLockPolicy;

/// Go `kv.CommitHook`'s `func(info string, err error)`. Equal when they are
/// the same hook.
#[derive(Clone)]
pub struct CommitHook(pub std::sync::Arc<dyn Fn(String, Option<String>) + Send + Sync>);

impl std::fmt::Debug for CommitHook {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("CommitHook")
    }
}

impl PartialEq for CommitHook {
    fn eq(&self, other: &Self) -> bool {
        std::sync::Arc::ptr_eq(&self.0, &other.0)
    }
}

impl Eq for CommitHook {}

/// Go `kv.BackgroundGoroutineLifecycleHooks`' `transaction.LifecycleHooks`.
/// Equal when they are the same hooks.
#[derive(Clone)]
pub struct BackgroundGoroutineLifecycleHooks(pub tikv_client::transaction::LifecycleHooks);

impl std::fmt::Debug for BackgroundGoroutineLifecycleHooks {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("BackgroundGoroutineLifecycleHooks")
    }
}

impl PartialEq for BackgroundGoroutineLifecycleHooks {
    fn eq(&self, other: &Self) -> bool {
        match (&self.0.pre, &other.0.pre) {
            (Some(left), Some(right)) => std::sync::Arc::ptr_eq(left, right),
            (None, None) => true,
            _ => false,
        }
    }
}

impl Eq for BackgroundGoroutineLifecycleHooks {}

/// Go `kv.CommitTSUpperBoundCheck`'s `func(commitTS uint64) bool`: a commit
/// ts it refuses fails the commit.
#[derive(Clone)]
pub struct CommitTsUpperBoundCheck(pub std::sync::Arc<dyn Fn(u64) -> bool + Send + Sync>);

impl std::fmt::Debug for CommitTsUpperBoundCheck {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("CommitTsUpperBoundCheck")
    }
}

impl PartialEq for CommitTsUpperBoundCheck {
    fn eq(&self, other: &Self) -> bool {
        std::sync::Arc::ptr_eq(&self.0, &other.0)
    }
}

impl Eq for CommitTsUpperBoundCheck {}

/// The ids of a session's temporary tables, refreshed by the session as its
/// infoschema changes; read by the commit's filter when it runs. Equal when
/// they are the same session's set.
#[derive(Clone, Debug, Default)]
pub struct TemporaryTableIds(
    pub std::sync::Arc<tidb_goruntime::sync::RwLock<std::collections::HashSet<i64>>>,
);

impl PartialEq for TemporaryTableIds {
    fn eq(&self, other: &Self) -> bool {
        std::sync::Arc::ptr_eq(&self.0, &other.0)
    }
}

impl Eq for TemporaryTableIds {}

impl SessionTransactionOptions {
    /// Applies the activation snapshot before the transaction is exposed.
    pub fn apply<S: crate::transaction::StoreClient>(
        self,
        transaction: &mut crate::transaction::TikvTxn<S>,
    ) {
        // Go `NewTiKVTxn`'s `txn.SetKVFilter(TiDBKVFilter{})`, which
        // `session.doCommit` replaces with `temporaryTableKVFilter` for a
        // transaction that may hold temporary rows.
        match self.temporary_tables {
            Some(tables) => transaction.set_kv_filter(std::sync::Arc::new(
                TemporaryTableKVFilter { tables },
            )),
            None => transaction.set_kv_filter(default_tidb_kv_filter()),
        }
        transaction.set_commit_protocol(self.commit_protocol);
        transaction.set_assertion_level(self.assertion_level);
        if self.entry_size_limit > 0 {
            transaction.set_entry_size_limit(self.entry_size_limit);
        }
        transaction.set_causal_consistency(!self.guarantee_linearizability);
        transaction.set_kv_variables(
            self.backoff_lock_fast,
            self.backoff_weight,
            self.disable_txn_file,
            self.txn_file_min_mutation_size,
            self.kill_signal.as_ref(),
        );
        if let Some(check) = self.commit_ts_upper_bound_check {
            transaction.set_commit_ts_upper_bound_check(check);
        }
        if let Some(source) = &self.request_source {
            transaction.set_request_source(source);
        }
        if self.write_level != tidb_kv::TxnWriteLevel::default() {
            transaction.set_write_level(self.write_level);
        }
        if let Some(context) = self.kv_context {
            transaction.set_statement_kv_context(context);
        }
        if let Some(hooks) = self.background_goroutine_lifecycle_hooks {
            transaction.set_background_goroutine_lifecycle_hooks(hooks.0);
        }
        if let Some(hook) = self.commit_hook {
            transaction.set_commit_hook(hook);
        }
    }

    /// Builds reusable lifecycle hooks over a session's commit wait group so
    /// the session can clone the `Arc` handles per transaction instead of
    /// allocating two closures per statement.
    #[must_use]
    pub fn lifecycle_hooks_for_wait_group(
        group: &std::sync::Arc<tidb_goruntime::wait_group::WaitGroup>,
    ) -> BackgroundGoroutineLifecycleHooks {
        let (pre, post) = (std::sync::Arc::clone(group), std::sync::Arc::clone(group));
        BackgroundGoroutineLifecycleHooks(tikv_client::transaction::LifecycleHooks {
            pre: Some(std::sync::Arc::new(move || pre.add(1))),
            post: Some(std::sync::Arc::new(move || post.done())),
        })
    }

    /// Attaches pre-built lifecycle hooks without allocating per-transaction closures.
    #[must_use]
    pub fn with_lifecycle_hooks(mut self, hooks: BackgroundGoroutineLifecycleHooks) -> Self {
        self.background_goroutine_lifecycle_hooks = Some(hooks);
        self
    }

    /// Go `txn.SetOption(kv.BackgroundGoroutineLifecycleHooks, ...)` over the
    /// session's commit wait group (`GetCommitWaitGroup`).
    #[must_use]
    pub fn with_commit_wait_group(mut self, group: &std::sync::Arc<tidb_goruntime::wait_group::WaitGroup>) -> Self {
        self.background_goroutine_lifecycle_hooks =
            Some(Self::lifecycle_hooks_for_wait_group(group));
        self
    }

    /// Go `txn.SetOption(kv.CommitHook, hook)` (`isolation/base.go`).
    #[must_use]
    pub fn with_commit_hook(mut self, hook: CommitHook) -> Self {
        self.commit_hook = Some(hook);
        self
    }

    /// The transaction's priority and disk-full option.
    #[must_use]
    pub const fn with_write_level(mut self, level: tidb_kv::TxnWriteLevel) -> Self {
        self.write_level = level;
        self
    }

    /// The source every request of the transaction carries.
    #[must_use]
    pub fn with_request_source(mut self, source: tidb_kv::RequestSource) -> Self {
        self.request_source = Some(source);
        self
    }

    /// Binds the session's statement ctx values to the transaction.
    #[must_use]
    pub fn with_statement_kv_context(
        mut self,
        context: tidb_kv::StatementKvContextCell,
    ) -> Self {
        self.kv_context = Some(context);
        self
    }

    /// Go `SetOptionsOnTxnActive`'s `kv.GuaranteeLinearizability`.
    #[must_use]
    pub fn with_guarantee_linearizability(mut self, guarantee: bool) -> Self {
        self.guarantee_linearizability = guarantee;
        self
    }

    /// Go `newOracleFuture`'s `UseLowResolutionTSO`.
    #[must_use]
    pub fn with_low_resolution_tso(mut self, low_resolution: bool) -> Self {
        self.low_resolution_tso = low_resolution;
        self
    }

    /// The session's `KVVars` kill half; see [`KvKillSignal`].
    #[must_use]
    pub fn with_kill_signal(mut self, kill_signal: KvKillSignal) -> Self {
        self.kill_signal = Some(kill_signal);
        self
    }

    /// The session's temporary tables, for the commit's filter.
    #[must_use]
    pub fn with_temporary_tables(mut self, tables: TemporaryTableIds) -> Self {
        self.temporary_tables = Some(tables);
        self
    }
}

/// Go `txn.TiDBKVFilter` (`pkg/store/driver/txn/txn_driver.go`): the pairs
/// the commit leaves out. An untouched index pair -- an UPDATE inside a
/// transaction writes one again only for the transaction's own reads -- is
/// never committed, and one that also presumes its key absent is an error.
#[derive(Clone, Copy, Debug, Default)]
pub struct TiDBKVFilter;

impl tikv_client::KvFilter for TiDBKVFilter {
    #[inline]
    fn is_unnecessary_key_value(
        &self,
        key: &[u8],
        value: &[u8],
        flags: tikv_client::MutationFlags,
    ) -> tikv_client::Result<bool> {
        let untouched = tidb_tablecodec::table_key::is_untouched_index_kv(key, value);
        if untouched && flags.presumes_key_not_exists() {
            return Err(untouched_index_error(key, value, flags));
        }
        Ok(untouched)
    }
}

#[cold]
fn untouched_index_error(
    key: &[u8],
    value: &[u8],
    flags: tikv_client::MutationFlags,
) -> tikv_client::Error {
    use tidb_tablecodec::table_key::hex;

    tikv_client::Error::StringError(format!(
        "unexpected path the untouched key={} value={} contains PresumeKeyNotExists flag keyFlags={}",
        hex(key),
        hex(value),
        flags.bits(),
    ))
}

/// Go `session.temporaryTableKVFilter`: a temporary table's pairs are never
/// committed; every other pair goes through [`TiDBKVFilter`].
#[derive(Clone, Debug)]
pub struct TemporaryTableKVFilter {
    tables: TemporaryTableIds,
}

impl tikv_client::KvFilter for TemporaryTableKVFilter {
    fn is_unnecessary_key_value(
        &self,
        key: &[u8],
        value: &[u8],
        flags: tikv_client::MutationFlags,
    ) -> tikv_client::Result<bool> {
        let tid = tidb_tablecodec::table_key::decode_table_id(key);
        if self
            .tables
            .0
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .contains(&tid)
        {
            return Ok(true);
        }
        TiDBKVFilter.is_unnecessary_key_value(key, value, flags)
    }
}

// Low-level storage and bootstrap callers have no SQL session. Preserve their
// explicit protocol selection and the native client's assertion default.
impl From<CommitProtocol> for SessionTransactionOptions {
    fn from(commit_protocol: CommitProtocol) -> Self {
        Self {
            commit_protocol,
            assertion_level: tidb_proto::KvrpcAssertionLevel::Off,
            kv_context: None,
            temporary_tables: None,
            entry_size_limit: 0,
            guarantee_linearizability: true,
            low_resolution_tso: false,
            backoff_lock_fast: tikv_client::kv::DEF_BACKOFF_LOCK_FAST,
            backoff_weight: tikv_client::kv::DEF_BACKOFF_WEIGHT,
            disable_txn_file: false,
            txn_file_min_mutation_size: 0,
            kill_signal: None,
            commit_ts_upper_bound_check: None,
            request_source: None,
            write_level: tidb_kv::TxnWriteLevel::default(),
            background_goroutine_lifecycle_hooks: None,
            commit_hook: None,
        }
    }
}

/// Bootstrap permissions for low-level TiKV storage operations without a SQL
/// session. SQL transaction activation must use its session variable snapshot.
///
/// The values a fresh session reads: Go `GlobalSystemVariableInitialValue`
/// turns async commit and 1PC on only when `config.GetGlobalConfig().Store`
/// is TiKV. A mock store (unistore) draws a 1PC commit ts from PD before its
/// write lands, so a reader that starts in between misses the write and
/// commits over it; Go never commits so there.
#[must_use]
pub fn bootstrap_commit_protocol() -> CommitProtocol {
    let environment = GlobalSysvarEnvironment {
        store_is_tikv: tidb_config::config_tree::config::get_global_config().store.0
            == tidb_config::store::STORE_TYPE_TIKV,
        in_test: false,
        next_gen: tidb_config_kerneltype::is_next_gen(),
    };
    CommitProtocol {
        async_commit: global_system_variable_initial_value(ENABLE_ASYNC_COMMIT, "OFF", environment)
            == ON,
        one_pc: global_system_variable_initial_value(ENABLE_1PC, "OFF", environment) == ON,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn untouched_index_error_preserves_key_value_and_all_flag_bits() {
        use tikv_client::{KeyFlags, KvFilter, MutationFlags};

        let key = b"t12345678_iabcdefgh\x00\xff";
        let value = b"\xff\x00\x811";
        for bits in [17, 4096, 12305] {
            let flags = MutationFlags::from(KeyFlags::from_bits(bits));
            let error = TiDBKVFilter
                .is_unnecessary_key_value(key, value, flags)
                .unwrap_err();
            assert_eq!(
                error.to_string(),
                format!(
                    "unexpected path the untouched key=7431323334353637385f69616263646566676800ff \
                     value=ff008131 contains PresumeKeyNotExists flag keyFlags={bits}"
                )
            );
        }
    }

    /// Go `temporaryTableKVFilter`: a temporary table's pair is never
    /// committed, whatever its value; another table's pair is judged by
    /// `TiDBKVFilter`; a table added to the set later is filtered too.
    #[test]
    fn temporary_table_pairs_are_filtered_out_of_the_commit() {
        use tikv_client::KvFilter;
        let ids = TemporaryTableIds::default();
        ids.0.write().unwrap().insert(5);
        let filter = TemporaryTableKVFilter { tables: ids.clone() };
        let record = |id: i64| {
            tidb_tablecodec::table_key::encode_row_key_with_handle(
                id,
                &tidb_tablecodec::table_key::RecordHandle::Int(1),
            )
        };
        let flags = tikv_client::MutationFlags::default();
        assert!(filter.is_unnecessary_key_value(&record(5), b"row", flags).unwrap());
        assert!(!filter.is_unnecessary_key_value(&record(6), b"row", flags).unwrap());
        ids.0.write().unwrap().insert(6);
        assert!(filter.is_unnecessary_key_value(&record(6), b"row", flags).unwrap());
    }

    /// A TiKV-backed node runs with both protocols on, and the registry default
    /// alone would have said otherwise; any other store runs with both off
    /// (Go `GlobalSystemVariableInitialValue`).
    #[test]
    fn a_tikv_backed_node_enables_both_faster_commit_protocols() {
        let restore = tidb_config::config_tree::config::restore_func();
        tidb_config::config_tree::config::update_global(|config| {
            config.store = tidb_config::store::StoreType(tidb_config::store::STORE_TYPE_TIKV.to_owned());
        });
        let protocol = bootstrap_commit_protocol();
        assert!(protocol.async_commit);
        assert!(protocol.one_pc);
        tidb_config::config_tree::config::update_global(|config| {
            config.store = tidb_config::store::StoreType(tidb_config::store::STORE_TYPE_UNISTORE.to_owned());
        });
        let protocol = bootstrap_commit_protocol();
        assert!(!protocol.async_commit);
        assert!(!protocol.one_pc);
        restore();

        let mock_store = GlobalSysvarEnvironment {
            store_is_tikv: false,
            in_test: false,
            next_gen: false,
        };
        assert_eq!(
            global_system_variable_initial_value(ENABLE_ASYNC_COMMIT, "OFF", mock_store),
            "OFF"
        );
        assert_eq!(
            global_system_variable_initial_value(ENABLE_1PC, "OFF", mock_store),
            "OFF"
        );
    }
}

/// Go's stateless `TiDBKVFilter{}`, shared by every transaction.
pub(crate) fn default_tidb_kv_filter() -> std::sync::Arc<dyn tikv_client::KvFilter> {
    static DEFAULT_TIDB_KV_FILTER: std::sync::LazyLock<std::sync::Arc<dyn tikv_client::KvFilter>> =
        std::sync::LazyLock::new(|| std::sync::Arc::new(TiDBKVFilter));
    std::sync::Arc::clone(&DEFAULT_TIDB_KV_FILTER)
}
