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

//! The session values a store transaction opens with.
//!
//! Go captures them once when a transaction activates
//! (`SetOptionsOnTxnActive`, `pkg/sessiontxn/isolation/base.go`). The
//! explicit-transaction state itself lives in the cluster node
//! (`cluster_session_node`), over Go's `BEGIN` activating at once and the
//! `autocommit = 0` transaction staying pending until a statement needs it;
//! this file used to hold a second, unused state machine that assumed `BEGIN`
//! is lazy, which Go's `OnInitialize` (`activeNow = true`) refutes.

use tidb_store_driver_txn::session_commit_protocol::SessionTransactionOptions;

/// A restricted operation without a retained SQL session starts with the
/// global values a new system session would inherit.
pub fn restricted_transaction_options(
    globals: &tidb_domain::global_sysvars::GlobalSysvars,
) -> tidb_store_driver_txn::session_commit_protocol::SessionTransactionOptions {
    options_from_getter(|name| {
        globals
            .get(name)
            .expect("transaction options are registered")
    })
}

fn options_from_getter<V: AsRef<str>>(
    get: impl Fn(&str) -> V,
) -> tidb_store_driver_txn::session_commit_protocol::SessionTransactionOptions {
    use tidb_variable::varsutil::{tidb_opt_assertion_level, AssertionLevel};
    use tidb_vardef::tidb_vars::{
        TIDB_ENABLE1_PC, TIDB_ENABLE_ASYNC_COMMIT, TIDB_TXN_ASSERTION_LEVEL,
    };
    options_from_values(
        get(TIDB_ENABLE_ASYNC_COMMIT).as_ref(),
        get(TIDB_ENABLE1_PC).as_ref(),
        match tidb_opt_assertion_level(get(TIDB_TXN_ASSERTION_LEVEL).as_ref()) {
            AssertionLevel::Off => tidb_proto::KvrpcAssertionLevel::Off,
            AssertionLevel::Fast => tidb_proto::KvrpcAssertionLevel::Fast,
            AssertionLevel::Strict => tidb_proto::KvrpcAssertionLevel::Strict,
        },
    )
}

/// Reads only the transaction assertion level without allocating full options.
#[must_use]
pub fn assertion_level_on_txn_active(
    vars: &tidb_variable::SessionVars,
) -> tidb_proto::KvrpcAssertionLevel {
    use tidb_variable::sysvar::StaticSysVarIndex;
    use tidb_variable::varsutil::{tidb_opt_assertion_level, AssertionLevel};
    static IDX_ASSERTION_LEVEL: StaticSysVarIndex =
        StaticSysVarIndex::new(tidb_vardef::tidb_vars::TIDB_TXN_ASSERTION_LEVEL);
    let raw = vars
        .system_value_at(IDX_ASSERTION_LEVEL.get())
        .expect("transaction options are registered");
    match tidb_opt_assertion_level(raw.as_ref()) {
        AssertionLevel::Off => tidb_proto::KvrpcAssertionLevel::Off,
        AssertionLevel::Fast => tidb_proto::KvrpcAssertionLevel::Fast,
        AssertionLevel::Strict => tidb_proto::KvrpcAssertionLevel::Strict,
    }
}

/// Go `SetOptionsOnTxnActive`: capture the validated session values once.
pub fn set_options_on_txn_active(vars: &tidb_variable::SessionVars) -> SessionTransactionOptions {
    use tidb_variable::sysvar::StaticSysVarIndex;
    use tidb_vardef::tidb_vars::{
        TIDB_BACKOFF_LOCK_FAST, TIDB_BACK_OFF_WEIGHT, TIDB_ENABLE1_PC, TIDB_ENABLE_ASYNC_COMMIT,
        TIDB_TXN_ENTRY_SIZE_LIMIT,
    };
    static IDX_ASYNC_COMMIT: StaticSysVarIndex = StaticSysVarIndex::new(TIDB_ENABLE_ASYNC_COMMIT);
    static IDX_ONE_PC: StaticSysVarIndex = StaticSysVarIndex::new(TIDB_ENABLE1_PC);
    static IDX_BACKOFF_LOCK_FAST: StaticSysVarIndex =
        StaticSysVarIndex::new(TIDB_BACKOFF_LOCK_FAST);
    static IDX_BACKOFF_WEIGHT: StaticSysVarIndex = StaticSysVarIndex::new(TIDB_BACK_OFF_WEIGHT);
    static IDX_ENTRY_SIZE_LIMIT: StaticSysVarIndex =
        StaticSysVarIndex::new(TIDB_TXN_ENTRY_SIZE_LIMIT);
    static IDX_ENABLE_TXN_FILE: StaticSysVarIndex =
        StaticSysVarIndex::new(tidb_vardef::tidb_vars::TIDB_ENABLE_TXN_FILE);
    static IDX_TXN_FILE_MIN_MUTATION_SIZE: StaticSysVarIndex =
        StaticSysVarIndex::new(tidb_vardef::tidb_vars::TIDB_TXN_FILE_MIN_MUTATION_SIZE);

    let get_at = |idx: &StaticSysVarIndex| {
        vars.system_value_at(idx.get())
            .expect("transaction options are registered")
    };
    let mut options = options_from_values(
        get_at(&IDX_ASYNC_COMMIT).as_ref(),
        get_at(&IDX_ONE_PC).as_ref(),
        assertion_level_on_txn_active(vars),
    );
    // Go `txn.SetVars(sessVars.KVVars)`, whose two knobs the variables set
    // through `tidbOptPositiveInt32` (anything but a positive number is the
    // client's default).
    let positive = |idx: &StaticSysVarIndex, default: i32| {
        get_at(idx)
            .as_ref()
            .parse::<i32>()
            .ok()
            .filter(|value| *value > 0)
            .unwrap_or(default)
    };
    options.backoff_lock_fast = positive(
        &IDX_BACKOFF_LOCK_FAST,
        tikv_client::kv::DEF_BACKOFF_LOCK_FAST,
    );
    options.backoff_weight = positive(&IDX_BACKOFF_WEIGHT, tikv_client::kv::DEF_BACKOFF_WEIGHT);
    // Go `tidb_enable_txn_file` / `tidb_txn_file_min_mutation_size`'s
    // `SetSession` (1f946991340): `KVVars.DisableTxnFile` is the variable's
    // inverse, the threshold `TidbOptUint64` (0 defers to the client config).
    options.disable_txn_file = !tidb_vardef::option_values::tidb_opt_on(get_at(&IDX_ENABLE_TXN_FILE).as_ref());
    options.txn_file_min_mutation_size = tidb_variable::varsutil::tidb_opt_uint64(
        get_at(&IDX_TXN_FILE_MIN_MUTATION_SIZE).as_ref(),
        tidb_vardef::defaults::DEF_TIDB_TXN_FILE_MIN_MUTATION_SIZE,
    );
    // Go `SetTxnOption`: `kv.RequestSourceInternal` for restricted SQL, the
    // session's `RequestSourceType`, and `kv.ExplicitRequestSourceType`.
    options.request_source = Some(tidb_kv::RequestSource {
        internal: vars.restricted_sql,
        source_type: vars.request_source_type.clone(),
        explicit_source_type: vars.explicit_request_source_type().to_owned(),
    });
    // Go `LazyTxn`'s activation: "overwrite entry size limit by sys var".
    options.entry_size_limit = get_at(&IDX_ENTRY_SIZE_LIMIT)
        .as_ref()
        .parse::<u64>()
        .unwrap_or(0);
    options
}

/// The options built from the three session values a transaction captures;
/// shared with the restricted operations that have no session.
pub fn options_from_values(
    async_commit: &str,
    one_pc: &str,
    assertion_level: tidb_proto::KvrpcAssertionLevel,
) -> SessionTransactionOptions {
    SessionTransactionOptions {
        commit_protocol: tidb_store_driver_txn::transaction::CommitProtocol {
            async_commit: tidb_vardef::option_values::tidb_opt_on(async_commit),
            one_pc: tidb_vardef::option_values::tidb_opt_on(one_pc),
        },
        assertion_level,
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
        background_goroutine_lifecycle_hooks: None,
        commit_hook: None,
    }
}

/// The global `innodb_lock_wait_timeout`.
pub fn global_lock_wait_timeout(vars: &tidb_domain::global_sysvars::GlobalSysvars) -> std::time::Duration {
    let seconds = vars
        .get("innodb_lock_wait_timeout")
        .ok()
        .and_then(|value| value.parse::<u64>().ok())
        .unwrap_or(tidb_vardef::defaults::DEF_INNODB_LOCK_WAIT_TIMEOUT as u64);
    std::time::Duration::from_secs(seconds)
}
