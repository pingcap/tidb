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

//! Session system and user variables.
//!
//! Go keeps every system variable in one process-wide registry
//! (`variable.GetSysVar`) holding a scope, a default value, and validation,
//! and each session keeps the values it has overridden. `SET` on a name the
//! registry does not know is `ErrUnknownSystemVar` (1193), and reading `@@x`
//! for an unknown name is `ErrUnknownSystemVariable` too.
//!
//! The registry itself is [`crate::sysvar`], which holds all 965 entries
//! captured from Go's own `GetSysVars()`, and the value validation Go's
//! `ValidateFromType` performs.
//!
//! GLOBAL scope: a session reads and writes the GLOBAL and INSTANCE tiers
//! through its `GlobalVarsAccessor` ([`crate::GlobalVarAccessor`], Go's
//! interface), which the session installs when it is created -- the node's
//! accessor over the domain's sysvar cache (`tidb_domain::global_sysvars`).
//! A brand new session copies the cache's session view once, at connect
//! ([`SessionVars::seed_from_globals`], Go
//! `loadCommonGlobalVariablesIfNeeded`) -- so a session opened AFTER a
//! `SET GLOBAL` sees the new value as its session default, while sessions
//! already open do not. A `SkipInit` variable is not copied: the session
//! reads its GLOBAL value at first use and keeps it.
//!
//! Per-variable effects that need the complete session remain at the session
//! layer: for example, `variables.rs` performs autocommit's OFF-to-ON commit,
//! while this module keeps Go's typed autocommit status in lockstep with the
//! normalized variable value.

use std::borrow::Cow;
use std::collections::HashMap;
use std::sync::Arc;
use tidb_goruntime::sync::Mutex;

use tidb_fixcontrol::OptimizerFixControl;

use crate::sysvar::{alias_of, get_sys_var, SysVarDef, ValidationError, SCOPE_SESSION};

/// Names a validation refusal the way the variable error surface reports it:
/// Go's `ErrWrongTypeForVar` (1232), `ErrWrongValueForVar` (1231) and the
/// bare `errors.Errorf` a `Validation` closure may raise.
///
/// One function rather than one per call site, because the three writers
/// (SESSION, GLOBAL/INSTANCE, and the read-only refusal in
/// `Session::check_max_allowed_packet_scope`) must agree: the same rejected
/// value has to name the same error whichever tier was being written.
pub fn validation_var_error(name: &str, value: &str, error: ValidationError) -> VarError {
    match error {
        ValidationError::WrongType => tidb_terror::MysqlError::from_terror(
            &crate::variable_errors::ERR_WRONG_TYPE_FOR_VAR
                .gen_with_stack_by_args(&[(name.to_ascii_lowercase()).into()]),
        ),
        ValidationError::WrongValue => tidb_terror::MysqlError::from_terror(
            &crate::variable_errors::ERR_WRONG_VALUE_FOR_VAR.gen_with_stack_by_args(&[
                (name.to_ascii_lowercase()).into(),
                (value.to_owned()).into(),
            ]),
        ),
        ValidationError::WrongValueWith(given) => tidb_terror::MysqlError::from_terror(
            &crate::variable_errors::ERR_WRONG_VALUE_FOR_VAR
                .gen_with_stack_by_args(&[(name.to_ascii_lowercase()).into(), given.into()]),
        ),
        ValidationError::SqlError(error) => tidb_terror::MysqlError::from_sql_error(error),
        ValidationError::Refused(message) => tidb_terror::MysqlError::unknown(message),
    }
}

/// Process-owned PD setting consumer. Detached cluster validation images do
/// not publish to this owner; committed reloads retain the installed binding.
/// Publication runs under the global image lock; implementations must not
/// reenter global-variable APIs from this callback.
pub trait PdRegionPolicy: std::fmt::Debug + Send + Sync {
    /// Applies Go EnableFollowerHandle to the process PD client.
    fn set_follower_handle(&self, enabled: bool);
    /// Applies Go EnableTSOFollowerProxy to the same process PD client.
    fn set_tso_follower_proxy(&self, _enabled: bool) {}
    /// Applies the maximum additional collection wait to the shared PD owner.
    fn set_tso_batch_wait(&self, _wait: std::time::Duration) {}
    /// Applies Go `opt.TSOClientRPCConcurrency` to the same process PD client.
    ///
    /// Go's `setPDClientDynamicOption` does not forward the variable's text:
    /// `TiDBTSOClientRPCMode` is an enum whose three choices each name a
    /// concurrency (`pkg/domain/domain_sysvars.go:92-106`), and the mapped
    /// integer is what reaches the client. [`tso_rpc_concurrency`] performs
    /// that mapping so both publication paths send the same number.
    fn set_tso_rpc_concurrency(&self, _concurrency: isize) {}
    /// Go `domain.setLowResolutionTSOUpdateInterval`
    /// (`tidb_low_resolution_tso_update_interval`): how often the store's
    /// oracle refreshes its low-resolution timestamp.
    fn set_low_resolution_tso_update_interval(&self, _interval: std::time::Duration) {}
    /// Applies Go `opt.EnableRouterClient` (`tidb_enable_batch_query_region`)
    /// to the same process PD client.
    fn set_enable_router_client(&self, _enabled: bool) {}
}

/// Go `variable.SetGlobalResourceControl`, called when
/// `tidb_enable_resource_control` changes: the domain's
/// `setGlobalResourceControl` (`domain_sysvars.go`) over the driver's
/// `EnableGlobalResourceControlFunc` / `DisableGlobalResourceControlFunc`,
/// which `tikv_driver.go`'s `init` binds to client-go's
/// `tikv.EnableResourceControl` / `DisableResourceControl` for the whole
/// process.
pub fn set_global_resource_control(enable: bool) {
    if enable {
        tikv_client::enable_resource_control();
    } else {
        tikv_client::disable_resource_control();
    }
}

/// The storage authority behind Go's `variable.SetExternalTimestamp` /
/// `GetExternalTimestamp`, which the domain fills
/// ([`crate::domain_slots::set_external_timestamp_funcs`]).
pub trait ExternalTimestampProvider: std::fmt::Debug + Send + Sync {
    /// Reads the current timestamp from the storage authority.
    fn get(&self) -> Result<u64, String>;
    /// Updates the timestamp under that authority's monotonicity rules.
    fn set(&self, ts: u64) -> Result<(), String>;
}

/// One read-mostly image of the node-wide variable tables.
///
/// [`GlobalSysvars::get`] used to answer through the authoritative
/// `Mutex<HashMap<String, String>>`: per statement execution that cost a lock,
/// a SipHash probe over a ~40-character name, and an owned String clone --
/// times the dozen-plus variables `Session::statement_context_ignoring`
/// re-reads every statement. Go pays none of that: its `SetSysVar` writes a
/// typed object once and every read is a field load. This image is the rust
/// equivalent at table granularity: rebuilt wholesale whenever a mutation
/// lands (`SET GLOBAL`, cluster loads), read lock-free otherwise, with each
/// slot holding an immutable `Arc<str>` so a read clones only the `Arc`.
/// Slot `i` mirrors registry entry `i`; the owning tier is static per
/// variable, so one flat table serves both maps.
#[derive(Debug, Clone)]
pub struct ResolvedGlobals {
    pub values: std::boxed::Box<[Option<Arc<str>>]>,
    /// Go's process-wide typed `vardef.OOMAction` atomic.
    pub oom_action: tidb_vardef::OomAction,
    /// Go's process-wide typed `vardef.EnableTmpStorageOnOOM` atomic.
    pub tmp_storage_on_oom: bool,
    /// Go's `config.GetGlobalConfig().Instance.CheckMb4ValueInUTF8` atomic
    /// (`sysvar.go`, the `tidb_check_mb4_value_in_utf8` instance hook).
    pub check_mb4_value_in_utf8: bool,
    /// Go's process-wide typed `vardef.EnableCheckConstraint` atomic.
    pub enable_check_constraint: bool,
}

impl Default for ResolvedGlobals {
    fn default() -> Self {
        Self {
            values: std::boxed::Box::default(),
            oom_action: tidb_vardef::OomAction::Cancel,
            tmp_storage_on_oom: true,
            check_mb4_value_in_utf8: true,
            enable_check_constraint: false,
        }
    }
}

impl ResolvedGlobals {
    /// Writes one slot by name; `None` records "at the registry default".
    pub fn note(&mut self, name: &str, value: Option<&str>) {
        if let Some(index) = crate::sysvar::sys_var_index_lookup(name) {
            if let Some(slot) = self.values.get_mut(index) {
                *slot = value.map(Arc::from);
            }
        }
    }
}

pub use crate::VarError;

impl crate::session_vars::SystemVars for SessionVars {
    fn get_system(&self, name: &str) -> Option<String> {
        SessionVars::get_system(self, name).ok()
    }
}

/// A session's system-variable state: the variables it has overridden (Go's
/// `SessionVars.systems`) plus the shared GLOBAL table.
///
/// User variables are NOT here. They live in one place -- the shared UserVars owner
/// [`crate::Session`] lends to every statement context -- because `@x := expr`
/// writes them from inside expression evaluation, mid-row; see
/// `tidb_sessionctx::StmtContext`'s `user_vars` field.
/// go `GetSessionVar`'s SysTimestamp hook: an explicit override that is not
/// the default (`'0'`, empty) reads back verbatim; anything else reads the
/// STATEMENT time, formatted like strconv.FormatFloat(v, 'f', -1, 64).
fn timestamp_hook_value(override_value: Option<&str>) -> String {
    if let Some(value) = override_value {
        if !value.is_empty() && value != "0" {
            return value.to_owned();
        }
    }
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default();
    let seconds = now.as_secs() as f64 + now.subsec_nanos() as f64 / 1e9;
    format_double(seconds)
}

/// The transaction timestamp visible to one SQL session: Go
/// `SessionVars.TxnCtx.StartTS`, which `tidb_current_ts` answers.
///
/// The handle is shared with statement contexts because an autocommit
/// transaction opens lazily on its first storage read, after expression
/// evaluation has already been wired. Publishing through this handle lets a
/// later expression in that same statement observe the timestamp without
/// allocating one for constant-only statements.
#[derive(Clone, Debug, Default)]
pub struct CurrentTso(Arc<std::sync::atomic::AtomicU64>);

impl CurrentTso {
    /// The shared cell's address: equal for clones of one handle.
    #[must_use]
    pub fn identity(&self) -> usize {
        Arc::as_ptr(&self.0) as usize
    }

    /// Publishes the timestamp of the transaction that just opened.
    pub fn publish(&self, tso: u64) {
        self.0.store(tso, std::sync::atomic::Ordering::Release);
    }

    /// Clears the completed transaction from the session.
    pub fn clear(&self) {
        self.publish(0);
    }

    /// Returns the signed value `TIDB_CURRENT_TSO()` exposes.
    #[must_use]
    pub fn value(&self) -> i64 {
        i64::try_from(self.0.load(std::sync::atomic::Ordering::Acquire)).unwrap_or(i64::MAX)
    }
}

/// Go `txnIsolationLevelOneShotState`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum TxnIsolationLevelOneShotState {
    /// Go `oneShotDef`: `tx_isolation_one_shot` is not set.
    Def,
    /// Go `oneShotSet`: set by the current statement.
    Set,
    /// Go `oneShotUse`: the level of the transaction that comes next.
    Use,
}

#[derive(Clone, Debug)]
enum LastTxnInfoValue {
    Ready(String),
    Started(u64),
    Committed {
        txn_scope: std::borrow::Cow<'static, str>,
        start_ts: u64,
        commit_ts: u64,
        txn_commit_mode: &'static str,
        async_commit_fallback: bool,
        one_pc_fallback: bool,
        err_msg: Option<String>,
        pipelined: bool,
        flush_wait_ms: i64,
    },
}

impl Default for LastTxnInfoValue {
    fn default() -> Self {
        Self::Ready(String::new())
    }
}

/// Go `SessionVars.LastTxnInfo`: one string the session and its
/// transaction's `kv.CommitHook` closure both reach.
#[derive(Clone, Debug, Default)]
pub struct LastTxnInfo(std::sync::Arc<tidb_goruntime::sync::Mutex<LastTxnInfoValue>>);

impl LastTxnInfo {
    /// The current value.
    #[must_use]
    pub fn get(&self) -> String {
        match &*self.0.lock().unwrap_or_else(std::sync::PoisonError::into_inner) {
            LastTxnInfoValue::Ready(s) => s.clone(),
            LastTxnInfoValue::Started(start_ts) => format!(
                r#"{{"txn_scope":"global","start_ts":{start_ts},"commit_ts":0,"txn_commit_mode":"","async_commit_fallback":false,"one_pc_fallback":false,"pipelined":false,"flush_wait_ms":0}}"#
            ),
            LastTxnInfoValue::Committed {
                txn_scope,
                start_ts,
                commit_ts,
                txn_commit_mode,
                async_commit_fallback,
                one_pc_fallback,
                err_msg,
                pipelined,
                flush_wait_ms,
            } => {
                if err_msg.as_deref().is_none_or(str::is_empty)
                    && !txn_scope.bytes().any(|b| b < 0x20 || b == b'"' || b == b'\\')
                    && !txn_commit_mode.bytes().any(|b| b < 0x20 || b == b'"' || b == b'\\')
                {
                    use std::fmt::Write as _;
                    let mut out = String::with_capacity(192);
                    let _ = write!(
                        out,
                        r#"{{"txn_scope":"{}","start_ts":{},"commit_ts":{},"txn_commit_mode":"{}","async_commit_fallback":{},"one_pc_fallback":{},"pipelined":{},"flush_wait_ms":{}}}"#,
                        txn_scope,
                        start_ts,
                        commit_ts,
                        txn_commit_mode,
                        async_commit_fallback,
                        one_pc_fallback,
                        pipelined,
                        flush_wait_ms,
                    );
                    out
                } else {
                    use std::fmt::Write as _;
                    let scope_json = serde_json::to_string(txn_scope.as_ref())
                        .expect("LastTxnInfo txn_scope marshals");
                    let mode_json = serde_json::to_string(*txn_commit_mode)
                        .expect("LastTxnInfo txn_commit_mode marshals");
                    let mut out = String::with_capacity(224);
                    let _ = write!(
                        out,
                        r#"{{"txn_scope":{},"start_ts":{},"commit_ts":{},"txn_commit_mode":{},"async_commit_fallback":{},"one_pc_fallback":{}"#,
                        scope_json,
                        start_ts,
                        commit_ts,
                        mode_json,
                        async_commit_fallback,
                        one_pc_fallback,
                    );
                    if let Some(err) = err_msg.as_deref().filter(|s| !s.is_empty()) {
                        let err_json =
                            serde_json::to_string(err).expect("LastTxnInfo error marshals");
                        let _ = write!(out, r#","error":{}"#, err_json);
                    }
                    let _ = write!(
                        out,
                        r#","pipelined":{},"flush_wait_ms":{}}}"#,
                        pipelined, flush_wait_ms,
                    );
                    out
                }
            }
        }
    }

    /// `sessVars.LastTxnInfo = info`.
    pub fn set(&self, info: String) {
        *self.0.lock().unwrap_or_else(std::sync::PoisonError::into_inner) =
            LastTxnInfoValue::Ready(info);
    }

    /// Lazily records `setLastTxnInfoBeforeTxnEnd` without eager JSON allocation.
    pub fn set_started(&self, start_ts: u64) {
        *self.0.lock().unwrap_or_else(std::sync::PoisonError::into_inner) =
            LastTxnInfoValue::Started(start_ts);
    }

    /// Lazily records a committed transaction's `TxnInfo` without eager JSON formatting.
    #[allow(clippy::too_many_arguments)]
    pub fn set_committed(
        &self,
        txn_scope: std::borrow::Cow<'static, str>,
        start_ts: u64,
        commit_ts: u64,
        txn_commit_mode: &'static str,
        async_commit_fallback: bool,
        one_pc_fallback: bool,
        err_msg: Option<String>,
        pipelined: bool,
        flush_wait_ms: i64,
    ) {
        *self.0.lock().unwrap_or_else(std::sync::PoisonError::into_inner) =
            LastTxnInfoValue::Committed {
                txn_scope,
                start_ts,
                commit_ts,
                txn_commit_mode,
                async_commit_fallback,
                one_pc_fallback,
                err_msg,
                pipelined,
                flush_wait_ms,
            };
    }
}

/// A statement's log text, rendered when first read (Go's `fmt.Stringer`
/// values such as `FormatSQL(...)`).
pub trait StatementText: Send + Sync + std::fmt::Debug {
    /// The rendered text.
    fn text(&self) -> &str;
}

/// Go `SessionVars.PrevStmt` (`fmt.Stringer`): the previous statement's text,
/// shared with the statement that produced it and rendered only when a slow
/// log or an error reads it.
#[derive(Clone, Debug, Default)]
pub struct PrevStmtText {
    ready: Option<String>,
    lazy: Option<std::sync::Arc<dyn StatementText>>,
}

impl PrevStmtText {

    /// Stores the previous statement's shared, lazily rendered text.
    pub fn set_lazy(&mut self, text: std::sync::Arc<dyn StatementText>) {
        self.ready = None;
        self.lazy = Some(text);
    }

    /// Returns the previous statement text, rendering it on first read.
    #[must_use]
    pub fn as_deref(&self) -> Option<&str> {
        match &self.lazy {
            Some(text) => Some(text.text()),
            None => self.ready.as_deref(),
        }
    }
}

/// Go `SessionVars.GetCharsetInfo`: a connection charset and collation.
pub type CharsetInfo = std::sync::Arc<(String, String)>;

/// What `SET_VAR` hints replaced that the running statement took before they
/// applied.
#[derive(Clone, Debug)]
pub struct BeforeSetVarHint {
    /// `sql_mode` as Go's `ResetContextOfStmt` read it.
    pub sql_mode: tidb_mysql::SqlMode,
    /// The time zone Go's `ResetContextOfStmt` read.
    pub time_zone: tidb_datatype::SessionTimeZone,
    /// The charset the statement was parsed with.
    charset_info: CharsetInfo,
}

#[derive(Clone, Debug)]
pub struct SessionVars {
    systems: HashMap<String, String>,
    /// Go `StatementContext.AppendWarning` as the sysvar hooks reach it: what a SET's
    /// `Validation` / `SetSession` / `SetGlobal` hooks appended, which the
    /// session moves onto the statement (see `crate::set_hooks`).
    pub(crate) stmt_warnings: Vec<tidb_context::SqlWarn>,
    /// See [`Self::before_set_var_hint`].
    before_set_var_hint: Option<BeforeSetVarHint>,
    /// See [`Self::set_prepared_charset_info`].
    prepared_charset_info: Option<CharsetInfo>,
    /// Go's typed `ServerStatusAutocommit` bit.
    ///
    /// The normalized system-variable text remains the SQL read authority;
    /// transaction, planner-cache, process-list, and wire-status consumers
    /// read this field exactly as Go reads `SessionVars.status`.
    autocommit: bool,
    /// Go `SessionVars.EnableDDLAnalyzeExecOpt` is a internal flag to notify
    /// internal session whether we do ddl analyze: such an ANALYZE also
    /// covers the indexes still in write-reorganization.
    pub enable_ddl_analyze_exec_opt: bool,
    /// Go's typed `SessionVars.SQLMode`, maintained by the sql_mode sysvar's
    /// `SetSession` hook and read directly by parser and executor consumers.
    sql_mode: tidb_mysql::SqlMode,
    /// Go's typed `SessionVars.MaxAllowedPacket`, maintained by the sysvar's
    /// `SetSession` hook and read directly by wire and builtin consumers.
    max_allowed_packet: u64,
    /// Go's `ServerStatusInTrans` bit (`InTxn` / `SetInTxn`).
    in_txn: bool,
    /// Go `SessionVars.ExplicitRequestSourceType` (`tidb_request_source_type`).
    explicit_request_source_type: String,
    /// Go `SessionVars.ScatterRegion` (`tidb_scatter_region`).
    scatter_region: String,
    /// Go `SessionVars.EnablePlanReplayedContinuesCapture`.
    enable_plan_replayed_continues_capture: bool,
    /// Go `SessionVars.EnablePlanReplayerCapture`.
    enable_plan_replayer_capture: bool,
    /// Go `SessionVars.GroupConcatMaxLen`.
    group_concat_max_len: u64,
    /// Go `SessionVars.PartitionPruneMode`.
    partition_prune_mode: String,
    /// Go `SessionVars.EnableINLJoinInnerMultiPattern`.
    enable_inl_join_inner_multi_pattern: bool,
    /// Go `SessionVars.TiFlashReplicaRead`.
    tiflash_replica_read: tidb_tiflash::ReplicaRead,
    /// Go `SessionVars.SessionAlias`.
    session_alias: String,
    /// Go `SessionVars.SlowLogRules.RawRules` while its `SlowLogRules` is
    /// set: the session's unbound slow-log rules, encoded; empty for none.
    slow_log_rules: String,
    /// Go's typed `SessionVars.MaxKeysRead`, maintained by the
    /// `tidb_max_keys_read` `SetSession` hook. The Go accessor returns this
    /// value only while a SELECT statement is active; callers pass that
    /// statement-shape bit to [`Self::max_keys_read`].
    max_keys_read: u64,
    /// Go's typed `SessionVars.MaxExecutionTime`, maintained by the
    /// `max_execution_time` `SetSession` hook and read by statement contexts
    /// as a millisecond deadline (zero means unlimited).
    max_execution_time: u64,
    /// Go `SessionVars.DMLMaxExecutionTime`: the timeout for transactional
    /// DML statements and COMMIT, in milliseconds; zero disables it.
    dml_max_execution_time: u64,
    /// Go `SessionVars.ForeignKeyChecks`, which the variable's Validation
    /// assigns for either scope.
    foreign_key_checks: bool,
    /// Go `SessionVars.EnableSharedLockUpgrade`, maintained by
    /// `tidb_enable_shared_lock_upgrade`'s `SetSession`.
    enable_shared_lock_upgrade: bool,
    /// Go `SessionVars.RcWriteCheckTS`, maintained by
    /// `tidb_rc_write_check_ts`'s `SetSession`.
    rc_write_check_ts: bool,
    /// Go `SessionVars.GuaranteeLinearizability`, maintained by
    /// `tidb_guarantee_linearizability`'s `SetSession`.
    guarantee_linearizability: bool,
    /// Go `SessionVars.EnableReuseChunk`, maintained by
    /// `tidb_enable_reuse_chunk`'s `SetSession`.
    enable_reuse_chunk: bool,
    /// Go `SessionVars.EnableExternalTSRead`, maintained by
    /// `tidb_enable_external_ts_read`'s `SetSession`.
    enable_external_ts_read: bool,
    /// Go `SessionVars.StoreBatchSize`, maintained by
    /// `tidb_store_batch_size`'s `SetSession`.
    store_batch_size: i64,
    /// Go `SessionVars.ConstraintCheckInPlacePessimistic`, maintained by
    /// `tidb_constraint_check_in_place_pessimistic`'s `SetSession`.
    constraint_check_in_place_pessimistic: bool,
    /// Go `SessionVars.InNonTransactionalDML`: a non-transactional DML and
    /// its internal statements are running.
    pub in_non_transactional_dml: bool,
    /// Go's typed `SessionVars.TimeZone`, resolved once by the time-zone
    /// `SetSession` hook rather than reparsed by every statement.
    time_zone: tidb_datatype::SessionTimeZone,
    /// Go SnapshotTS: resolved by SET in that session's location, not on each read.
    snapshot_ts: u64,
    txn_read_ts: u64,
    txn_read_ts_used: bool,
    /// Go `SessionVars.txnIsolationLevelOneShot`: the level `SET TRANSACTION
    /// ISOLATION LEVEL` (the `tx_isolation_one_shot` hook) gives the next
    /// transaction, and where it stands in its one-shot lifecycle.
    txn_isolation_level_one_shot: (TxnIsolationLevelOneShotState, String),
    /// Go's typed `SessionVars.SelectLimit`, maintained by the
    /// `sql_select_limit` `SetSession` hook. `u64::MAX` is the unlimited
    /// default and any smaller value caps top-level SELECT/set results.
    select_limit: u64,
    /// Go's typed `SessionVars.SelectivityFactor`, maintained by the
    /// `tidb_opt_selectivity_factor` `SetSession` hook.
    selectivity_factor: f64,
    /// Go's typed `SessionVars.MultiStatementMode`: OFF=0, ON=1, WARN=2.
    /// The normalized enum value drives COM_QUERY multi-statement admission.
    multi_statement_mode: u8,
    /// Go's typed `SessionVars.EnablePreparedPlanCache`, maintained by the
    /// `tidb_enable_prepared_plan_cache` sysvar's `SetSession` hook.
    enable_prepared_plan_cache: bool,
    /// Go's typed `SessionVars.SharedLockPromotion`, maintained by the
    /// `tidb_enable_shared_lock_promotion` sysvar's `SetSession` hook.
    shared_lock_promotion: bool,
    /// Go's typed `SessionVars.EnableWindowFunction`, maintained by the
    /// `tidb_enable_window_function` sysvar's `SetSession` hook.
    enable_window_function: bool,
    /// Go's typed `SessionVars.EnableMView`, maintained by the
    /// `tidb_mview_enable` sysvar's `SetSession` hook.
    enable_mview: bool,
    /// Go master's typed `SessionVars.EnableFullOuterJoin`, maintained by
    /// the `tidb_enable_full_outer_join` sysvar's `SetSession` hook.
    enable_full_outer_join: bool,
    /// Go's typed `SessionVars.EnableRedactLog`, written by both the
    /// `SetSession` and the `SetGlobal` hook of `tidb_redact_log`.
    enable_redact_log: String,
    /// Go `SessionVars.SlowTxnThreshold`, in milliseconds, maintained by the
    /// `tidb_slow_txn_log_threshold` `SetSession` hook.
    slow_txn_threshold: u64,
    /// Go's typed `SessionVars.TiFlashMaxBytesBeforeExternalJoin`, maintained
    /// by the corresponding TiFlash threshold `SetSession` hook.
    ti_flash_max_bytes_before_ext_join: i64,
    /// Go's typed `SessionVars.TiFlashMaxBytesBeforeExternalGroupBy`.
    ti_flash_max_bytes_before_ext_agg: i64,
    /// Go's typed `SessionVars.TiFlashMaxBytesBeforeExternalSort`.
    ti_flash_max_bytes_before_ext_sort: i64,
    /// Go's typed `SessionVars.TiFlashMemQuotaQueryPerNode`.
    ti_flash_mem_quota_query_per_node: i64,
    /// Go's typed `SessionVars.MemQuotaQuery`: the byte quota each
    /// statement's tracker takes when it starts (`tidb_mem_quota_query`'s
    /// `SetSession`; Go tests assign it directly).
    pub mem_quota_query: i64,
    /// Go's typed `SessionVars.CopTiFlashConcurrencyFactor`, which the cost
    /// model reads (`tidb_opt_tiflash_concurrency_factor`'s `SetSession`); a
    /// `skipInit` variable, so reading it never stores the global into the
    /// session as `GetSessionOrGlobalSystemVar` would.
    pub cop_tiflash_concurrency_factor: f64,
    /// Go's typed `SessionVars.TiFlashQuerySpillRatio`.
    ti_flash_query_spill_ratio: f64,
    /// Go's typed `SessionVars.PessimisticTransactionFairLocking`.
    pessimistic_transaction_fair_locking: bool,
    /// Go's typed `SessionVars.BulkDMLEnabled`, maintained by
    /// `tidb_dml_type`'s SetSession hook.
    bulk_dml_enabled: bool,
    /// Go's typed replica-read selection, maintained by the
    /// `tidb_replica_read` SetSession hook.
    replica_read: tidb_kv::ReplicaReadType,
    /// Go's typed `SessionVars.AnalyzeStoreBatchSize`, maintained by the
    /// `tidb_analyze_store_batch_size` SetSession hook. Zero disables
    /// Analyze store batching.
    analyze_store_batch_size: i64,
    /// Go's typed `SessionVars.QueryCopStoreLimit`, maintained by the
    /// `tidb_query_cop_store_limit` SetSession hook. Zero disables the
    /// per-store query limiter.
    query_cop_store_limit: i64,
    /// Bumped by every mutation of `systems`, so a caller can cache what it
    /// PARSES out of the raw text -- chiefly the optimizer's cost environment
    /// -- and re-derive only when a `SET`
    /// actually happened. Go holds the same products as typed fields on
    /// `SessionVars` updated by each variable's `SetSession` hook; a
    /// generation stamp buys that read cost without a hook per variable.
    /// Session-scoped reads never consult the shared globals
    /// (`get_system`'s fallback is the static default), so this counter
    /// alone is a complete invalidation key for them.
    generation: u64,
    /// Parsed authority kept in lockstep with the raw system-variable text.
    optimizer_fix_control: OptimizerFixControl,
    /// The session-tier read-mostly image (`ResolvedGlobals`, same shape as
    /// the global one): rebuilt whenever `systems` mutates, consulted by
    /// [`Self::get_system`] ahead of the authoritative map so a statement's
    /// dozens of variable reads cost one fixed-seed probe plus an `Arc` slot
    /// check instead of a SipHash probe and a String clone apiece.
    session_resolved: ResolvedGlobals,
    /// Go `SessionVars.GlobalVarsAccessor`: the GLOBAL and INSTANCE tiers,
    /// which the session installs when it is created (Go `createSession`
    /// sets it to the session itself). `None` until then, Go's nil.
    pub(crate) globals: Option<Arc<dyn crate::GlobalVarAccessor>>,
    /// The keyspace runtime's values of the vardef global statics
    /// (multi-keyspace design §6.3), taken from the global tier the session
    /// was created over; `None` reads the process statics.
    vardef: Option<Arc<tidb_vardef::VardefSnapshot>>,
    /// Go `SessionVars.CommonGlobalLoaded`: whether the session has taken its
    /// copy of the global tier ([`Self::load_common_global_variables_if_needed`]).
    common_global_loaded: bool,
    /// The GLOBAL values this session read for variables `SkipInit` left
    /// out of its copy; see [`Self::unseeded_global_value`].
    first_read_globals: FirstReadGlobals,
    /// Go `len(SessionVars.PreparedStmts)`: the prepared statements this
    /// session holds in [`PREPARED_STMT_COUNT`].
    prepared_stmt_entries: i64,
    /// Go `SessionVars.InMultiStmts`: the running COM_QUERY text holds more
    /// than one statement, which keeps the non-prepared plan cache out.
    /// (Go `SessionVars.InMultiStmts`.)
    pub in_multi_stmts: bool,
    /// Go `SessionVars.SysWarningCount` / `SysErrorCount`: the PREVIOUS
    /// statement's counts, which is what `@@warning_count` and
    /// `@@error_count` report.
    ///
    /// `ResetContextOfStmt` snapshots them from the outgoing
    /// `StmtCtx.NumErrorWarnings()` at every statement start, whatever the
    /// incoming statement is -- unlike the buffer above, which only the
    /// statements that REPORT warnings inherit. Reading the buffer instead
    /// answered `0` for every statement that is not one of those three.
    /// (Go `SessionVars.SysWarningCount`.)
    pub sys_warning_count: usize,
    /// Go `TxnCtx.StartTS`: the open transaction's start timestamp, `0`
    /// when none is open.
    pub current_tso: CurrentTso,
    /// Go `SessionVars.Rng`: the session's `RAND()` generator, seeded from
    /// the wall clock (`mathutil.NewWithTime()`) and by `rand_seed1` /
    /// `rand_seed2`'s `SetSession`; statement contexts share it.
    pub rng: Arc<tidb_mathutil::MysqlRng>,
    /// Go `StmtCtx.StmtType == "Set"`: the running statement is a user's
    /// `SET`, which some variables' `Validation` refuses more of than a
    /// programmatic `SetSystemVar` (`max_allowed_packet`'s SESSION scope).
    pub stmt_type_is_set: bool,
    /// The running statement is a `DO`, which Rust evaluates as a projection
    /// query but Go's `ResetContextOfStmt` puts in its `default` branch.
    pub stmt_type_is_do: bool,
    /// Go `SessionVars.SysErrorCount`.
    pub sys_error_count: usize,
    /// Go `SessionVars.User`: the login and the account it matched, `None`
    /// until a front end authenticates one. A name may hold any character,
    /// `@` too: never join its parts to split them again.
    pub user: Option<std::sync::Arc<tidb_parser::auth::UserIdentity>>,
    /// Go `SessionVars.ConnectionInfo`.
    pub connection_info: Option<std::sync::Arc<crate::connection_info::ConnectionInfo>>,
    /// Go `SessionVars.ActiveRoles`: the `(user, host)` of each role `SET
    /// ROLE` activated for this session.
    pub active_roles: std::sync::Arc<Vec<(String, String)>>,
    /// Go `SessionVars.ConnectionID`, which `CONNECTION_ID()` reports.
    /// `None` for a session with no connection identity, where the builtin
    /// answers NULL like `CURRENT_USER()` does for an unauthenticated one.
    /// (Go `SessionVars.ConnectionID`.)
    pub connection_id: Option<u64>,
    /// Go `SessionVars.ClientCapability`: the capability word the front end
    /// negotiated (`cc.capability`).
    pub client_capability: u32,
    /// Go `SessionVars.EnableRowLevelChecksum`: `NewSessionVars` copies
    /// `vardef.EnableRowLevelChecksum` when the session is created.
    pub enable_row_level_checksum: bool,
    /// Go `SessionVars.PrevLastInsertID`: the id `LAST_INSERT_ID()` reports,
    /// which only a statement that ALLOCATED an auto value updates.
    /// (Go `SessionVars.LastInsertID`.)
    pub last_insert_id: u64,
    /// Go `SessionVars.InSetSessionStatesStmt`: the running statement is
    /// `SET SESSION_STATES`, which keeps the previous `ROW_COUNT()`.
    pub in_set_session_states_stmt: bool,
    /// The id the last statement allocated, which the OK packet carries and
    /// which is 0 for a statement that allocated nothing.
    /// (Go `SessionVars.StmtCtx.InsertID`.)
    pub statement_insert_id: u64,
    /// Go `StmtCtx.PrevAffectedRows`, which is all `ROW_COUNT()` reports: the
    /// preceding statement's affected rows, `-1` after a SELECT, `0`
    /// otherwise. Derived once at the statement boundary from
    /// [`Session::statement_kind`], so the function and the OK packet cannot
    /// disagree about what the statement did.
    /// (Go `SessionVars.PrevAffectedRows / StmtCtx.PrevAffectedRows`.)
    pub prev_row_count: i64,
    /// Go `SessionVars.LastFoundRows`: the row count of the last result set
    /// drained to EOF. Non-result statements leave it unchanged.
    /// (Go `SessionVars.LastFoundRows`.)
    pub last_found_rows: u64,
    /// Go `SessionVars.CurrentDBChanged`: a `USE` switched databases since
    /// the last slow-log entry, which then prints `use <db>;`.
    /// (Go `SessionVars.the CurrentDB change flag`.)
    pub current_db_changed: bool,
    /// Go `SessionVars.PrevStmt`: the previous statement's loggable text
    /// (`GetTextToLog(false)`), which a slow `COMMIT` prints as `Prev_stmt`.
    /// (Go `SessionVars.PrevStmt`.)
    pub prev_stmt_text: PrevStmtText,
    /// Go `SessionVars.FoundInPlanCache`: whether the statement RUNNING now
    /// found its plan in the cache. Reset for every statement.
    /// (Go `SessionVars.FoundInPlanCache`.)
    pub found_in_plan_cache: bool,
    /// Go `SessionVars.PrevFoundInPlanCache`, which is what
    /// `@@last_plan_from_cache` reads -- the PRECEDING statement's value,
    /// promoted at the statement boundary, since the reading `SELECT` is
    /// itself never cacheable and would otherwise always answer 0.
    /// (Go `SessionVars.PrevFoundInPlanCache`.)
    pub prev_found_in_plan_cache: bool,
    /// Go `SessionVars.preUseChunkAlloc`, promoted from the previous
    /// statement by `ExchangeChunkStatus`; `@@last_sql_use_alloc` reads it.
    /// (Go `SessionVars.PreUseChunkAlloc`.)
    pub pre_use_chunk_alloc: bool,
    /// Go `SessionVars.CurrentDB`: the schema an unqualified name resolves in.
    /// Empty means no database is selected, which is Go's `ErrNoDB` case.
    /// (Go `SessionVars.CurrentDB`.)
    pub current_db: String,
    /// Go `session.sandboxMode`: this connection logged in with an EXPIRED
    /// password while the server allowed it, so it may run nothing but the
    /// `SET PASSWORD` / `ALTER USER` that fixes the password. Set by the
    /// front end from the login's verdict, cleared by the statement that
    /// stores a new password.
    /// (Go `SessionVars.InSandBoxMode`.)
    pub sandbox_mode: bool,
    /// Go `SessionVars.FoundInBinding`: whether the statement RUNNING now
    /// took its hints from a binding.
    /// (Go `SessionVars.FoundInBinding`.)
    pub found_in_binding: bool,
    /// Go `SessionVars.PrevFoundInBinding`, which is what
    /// `@@last_plan_from_binding` reads -- the PRECEDING statement's value,
    /// promoted at the statement boundary for the same reason
    /// `@@last_plan_from_cache` is.
    /// (Go `SessionVars.PrevFoundInBinding`.)
    pub prev_found_in_binding: bool,
    /// Go `SessionVars.ResourceGroupName`: the connection's selected resource
    /// group. A statement-level `RESOURCE_GROUP` hint may override this value
    /// for one statement, but never mutates it.
    /// (Go `SessionVars.ResourceGroupName`.)
    pub resource_group: String,
    /// Go `SessionVars.InRestrictedSQL`.
    pub restricted_sql: bool,
    /// Go master `SessionVars.InMViewMaintenance`: the session runs a
    /// materialized view's maintenance (build, refresh, log purge), whose
    /// restricted SQL may write the view, its log and its shadow table.
    pub in_mview_maintenance: bool,
    /// Go `SessionVars.InternalSQLScanUserTable`: the session's restricted SQL
    /// scans user tables (a TTL scan, a materialized view log scan), so it
    /// collects predicate columns and waits for statistics as user SQL does.
    pub internal_sql_scan_user_table: bool,
    /// Go `SessionVars.TTLJobID`: the TTL job whose scan or delete transaction
    /// runs, empty outside one.
    pub ttl_job_id: String,
    /// Go `SessionVars.RequestSourceType`: the source the session's requests
    /// carry, the running statement's label (`session.setRequestSource`).
    pub request_source_type: std::borrow::Cow<'static, str>,
    /// Go `SessionVars.DiskFullOpt`: whether the session's next transaction may
    /// write to a store whose disk is almost full.
    pub disk_full_opt: tikv_client::proto::kvrpcpb::DiskFullOpt,
    /// Go `SessionVars.TLSConnectionState`: the connection's negotiated TLS
    /// state, `None` for a connection without TLS.
    pub tls_connection_state: Option<TlsConnectionState>,
    /// Go `SessionVars.CompressionAlgorithm`: `mysql.CompressionNone`,
    /// `CompressionZlib` or `CompressionZstd`.
    pub compression_algorithm: u8,
    /// Go `SessionVars.CompressionLevel`: the zstd level the client asked for.
    pub compression_level: i32,
    /// Go `SessionVars.KeysExamined`: the keys this session's coprocessor
    /// reads processed, the `tidb_keys_examined` status.
    pub keys_examined: u64,
    /// Go `SessionVars.preparedStmtID`.
    pub prepared_statement_id: u32,
    /// Go `SessionVars.LastTxnInfo` (`pkg/sessionctx/variable/session.go:1467`):
    /// client-go's `TxnInfo` JSON for the last transaction that ACTIVATED --
    /// full (with `commit_ts`) after a commit, start-only otherwise, and
    /// untouched by a statement that never took a timestamp (`SELECT 1`).
    /// Empty until the first one, as Go's is.
    /// (Go `SessionVars.LastTxnInfo`.) Shared with the transaction's
    /// `kv.CommitHook`, which writes it as Go's closure over `sessVars` does.
    pub last_txn_info: LastTxnInfo,
    /// Go `SessionVars.LastCommitTS`: retained across read-only transactions.
    pub last_commit_ts: u64,
    /// Go `SessionVars.LastQueryInfo`, exposed by the read-only
    /// `tidb_last_query_info` getter.
    pub last_query_info: tidb_sessionstates::QueryInfo,
    /// Go `SessionVars.LastDDLInfo`: the query and sequence number of the
    /// last DDL job this session waited for.
    pub last_ddl_info: tidb_sessionstates::LastDDLInfo,
    /// Go `SessionVars.LastPlanReplayerToken`, read by the read-only
    /// `tidb_last_plan_replayer_token`.
    pub last_plan_replayer_token: String,
    /// Go `SessionVars.InPlanReplayer`, set while the plan replayer runs its
    /// EXPLAINs.
    pub in_plan_replayer: bool,
    /// Go `SessionVars.PlanReplayerFinishedTaskKey`: the keys this
    /// session's continuous capture already sent.
    pub plan_replayer_finished_task_key: std::collections::HashSet<tidb_replayer::PlanReplayerTaskKey>,
    /// Go `SessionVars.DefaultCollationForUTF8MB4`, maintained by `default_collation_for_utf8mb4`'s `SetSession`.
    pub(crate) default_collation_for_utf8mb4: String,
    /// Go `SessionVars.AllowWriteRowID`, maintained by `tidb_opt_write_row_id`'s `SetSession`.
    pub(crate) allow_write_row_id: bool,
    /// Go `SessionVars.EnableStableResultMode`, maintained by `tidb_enable_ordered_result_mode`'s `SetSession`.
    pub(crate) enable_stable_result_mode: bool,
    /// Go `SessionVars.SysdateIsNow`, maintained by `tidb_sysdate_is_now`'s `SetSession`.
    pub(crate) sysdate_is_now: bool,
    /// Go `SessionVars.SkipASCIICheck`, maintained by `tidb_skip_ascii_check`'s `SetSession`.
    pub(crate) skip_ascii_check: bool,
    /// Go `SessionVars.SkipUTF8Check`, maintained by `tidb_skip_utf8_check`'s `SetSession`.
    pub(crate) skip_utf8_check: bool,
    /// Go `SessionVars.AllowAutoRandExplicitInsert`, maintained by `allow_auto_random_explicit_insert`'s `SetSession`.
    pub(crate) allow_auto_rand_explicit_insert: bool,
    /// Go `SessionVars.ShardAllocateStep`, maintained by `tidb_shard_allocate_step`'s `SetSession`.
    pub(crate) shard_allocate_step: u64,
    /// Go `SessionVars.EnableNoBackslashEscapesInLike`, maintained by `tidb_enable_no_backslash_escapes_in_like`'s `SetSession`.
    pub(crate) enable_no_backslash_escapes_in_like: bool,
    /// Go `SessionVars.DivPrecisionIncrement`, maintained by `div_precision_increment`'s `SetSession`.
    pub(crate) div_precision_increment: u32,
    /// Go `SessionVars.WindowingUseHighPrecision`, maintained by `windowing_use_high_precision`'s `SetSession`.
    pub(crate) windowing_use_high_precision: bool,
    /// Go `SessionVars.EnablePipelinedWindowExec`, maintained by `tidb_enable_pipelined_window_function`'s `SetSession`.
    pub(crate) enable_pipelined_window_exec: bool,
    /// Go `SessionVars.CTEMaxRecursionDepth`, maintained by `cte_max_recursion_depth`'s `SetSession`.
    pub(crate) cte_max_recursion_depth: i64,
    /// Go `SessionVars.TiDBOptJoinReorderThreshold`, maintained by `tidb_opt_join_reorder_threshold`'s `SetSession`.
    pub(crate) tidb_opt_join_reorder_threshold: i32,
    /// Go `SessionVars.DefaultStrMatchSelectivity`, maintained by `tidb_default_string_match_selectivity`'s `SetSession`.
    pub(crate) default_str_match_selectivity: f64,
    /// Go `SessionVars.EnablePseudoForOutdatedStats`, maintained by `tidb_enable_pseudo_for_outdated_stats`'s `SetSession`.
    pub(crate) enable_pseudo_for_outdated_stats: bool,
    /// Go `SessionVars.StatsLoadSyncWait`, maintained by `tidb_stats_load_sync_wait`'s `SetSession`.
    pub(crate) stats_load_sync_wait: u64,
    /// Go `SessionVars.OptIndexPruneThreshold`, maintained by `tidb_opt_index_prune_threshold`'s `SetSession`.
    pub(crate) opt_index_prune_threshold: i32,
    /// Go `SessionVars.RangeMaxSize`, maintained by `tidb_opt_range_max_size`'s `SetSession`.
    pub(crate) range_max_size: i64,
    /// Go `SessionVars.RangeMaxCount` (master #70768), maintained by
    /// `tidb_opt_range_max_count`'s `SetSession`.
    pub(crate) range_max_count: i64,
    /// Go `SessionVars.OptPrefixIndexSingleScan`, maintained by `tidb_opt_prefix_index_single_scan`'s `SetSession`.
    pub(crate) opt_prefix_index_single_scan: bool,
    /// Go `SessionVars.allowPreferRangeScan`, maintained by `tidb_opt_prefer_range_scan`'s `SetSession`.
    pub(crate) allow_prefer_range_scan: bool,
    /// Go `SessionVars.OptimizerUseInvisibleIndexes`, maintained by `tidb_opt_use_invisible_indexes`'s `SetSession`.
    pub(crate) optimizer_use_invisible_indexes: bool,
    /// Go `SessionVars.AlwaysKeepJoinKey`, maintained by `tidb_opt_always_keep_join_key`'s `SetSession`.
    pub(crate) always_keep_join_key: bool,
    /// Go `SessionVars.AllowAggPushDown`, maintained by `tidb_opt_agg_push_down`'s `SetSession`.
    pub(crate) allow_agg_push_down: bool,
    /// Go `SessionVars.Enable3StageDistinctAgg`, maintained by `tidb_opt_three_stage_distinct_agg`'s `SetSession`.
    pub(crate) enable_3_stage_distinct_agg: bool,
    /// Go `SessionVars.Enable3StageMultiDistinctAgg`, maintained by `tidb_opt_enable_three_stage_multi_distinct_agg`'s `SetSession`.
    pub(crate) enable_3_stage_multi_distinct_agg: bool,
    /// Go `SessionVars.TiFlashPreAggMode`, maintained by `tiflash_hashagg_preaggregation_mode`'s `SetSession`.
    pub(crate) tiflash_pre_agg_mode: String,
    /// Go `SessionVars.OptPartialOrderedIndexForTopN`, maintained by `tidb_opt_partial_ordered_index_for_topn`'s `SetSession`.
    pub(crate) opt_partial_ordered_index_for_topn: String,
    /// Go `SessionVars.EnableUnsafeSubstitute`, maintained by `tidb_enable_unsafe_substitute`'s `SetSession`.
    pub(crate) enable_unsafe_substitute: bool,
    /// Go `SessionVars.enableForceInlineCTE`, maintained by `tidb_opt_force_inline_cte`'s `SetSession`.
    pub(crate) enable_force_inline_cte: bool,
    /// Go `SessionVars.EnableMPPSharedCTEExecution`, maintained by `tidb_opt_enable_mpp_shared_cte_execution`'s `SetSession`.
    pub(crate) enable_mpp_shared_cte_execution: bool,
    /// Go `SessionVars.EnableAdvancedJoinHint`, maintained by `tidb_opt_advanced_join_hint`'s `SetSession`.
    pub(crate) enable_advanced_join_hint: bool,
    /// Go `SessionVars.EnableSemiJoinRewrite`, maintained by `tidb_opt_enable_semi_join_rewrite`'s `SetSession`.
    pub(crate) enable_semi_join_rewrite: bool,
    /// Go `SessionVars.EnableAlternativeLogicalPlans`, maintained by `tidb_opt_enable_alternative_logical_plans`'s `SetSession`.
    pub(crate) enable_alternative_logical_plans: bool,
    /// Go `SessionVars.ExplainNonEvaledSubQuery`, maintained by `tidb_opt_enable_non_eval_scalar_subquery`'s `SetSession`.
    pub(crate) explain_non_evaled_sub_query: bool,
    /// Go `SessionVars.allowInSubqToJoinAndAgg`, maintained by `tidb_opt_insubq_to_join_and_agg`'s `SetSession`.
    pub(crate) set_allow_in_subq_to_join_and_agg: bool,
    /// Go `SessionVars.EnableNoDecorrelateInSelect`, maintained by `tidb_opt_enable_no_decorrelate_in_select`'s `SetSession`.
    pub(crate) enable_no_decorrelate_in_select: bool,
    /// Go `SessionVars.enableSkipScan`, maintained by `tidb_opt_enable_skip_scan`'s `SetSession`.
    pub(crate) enable_skip_scan: bool,
    /// Go `SessionVars.EnableSkewDistinctAgg`, maintained by `tidb_opt_skew_distinct_agg`'s `SetSession`.
    pub(crate) enable_skew_distinct_agg: bool,
    /// Go `SessionVars.EnableAdvancedJoinReorder`, maintained by `tidb_opt_enable_advanced_join_reorder`'s `SetSession`.
    pub(crate) enable_advanced_join_reorder: bool,
    /// Go `SessionVars.ConstraintCheckInPlace`, maintained by `tidb_constraint_check_in_place`'s `SetSession`.
    pub(crate) constraint_check_in_place: bool,
    /// Go `SessionVars.OptOrderingIdxSelRatio`, maintained by `tidb_opt_ordering_index_selectivity_ratio`'s `SetSession`.
    pub(crate) opt_ordering_idx_sel_ratio: f64,
    /// Go `SessionVars.CartesianJoinOrderThreshold`, maintained by `tidb_opt_cartesian_join_order_threshold`'s `SetSession`.
    pub(crate) cartesian_join_order_threshold: f64,
    /// Go `SessionVars.IndexJoinMaxScanRowsRatio`, maintained by `tidb_opt_index_join_max_scan_rows_ratio`'s `SetSession`.
    pub(crate) index_join_max_scan_rows_ratio: f64,
    /// Go `SessionVars.OptOrderingIdxSelThresh`, maintained by `tidb_opt_ordering_index_selectivity_threshold`'s `SetSession`.
    pub(crate) opt_ordering_idx_sel_thresh: f64,
    /// Go `SessionVars.AllowProjectionPushDown`, maintained by `tidb_opt_projection_push_down`'s `SetSession`.
    pub(crate) allow_projection_push_down: bool,
    /// Go `SessionVars.AllowDistinctAggPushDown`, maintained by `tidb_opt_distinct_agg_push_down`'s `SetSession`.
    pub(crate) allow_distinct_agg_push_down: bool,
    /// Go `SessionVars.enableCascadesPlanner`, maintained by `tidb_enable_cascades_planner`'s `SetSession`.
    pub(crate) enable_cascades_planner: bool,
    /// Go `SessionVars.DisableHashJoin (negated)`, maintained by `tidb_opt_enable_hash_join`'s `SetSession`.
    pub(crate) enable_hash_join: bool,
    /// Go `SessionVars.OptimizerEnableNAAJ`, maintained by `tidb_enable_null_aware_anti_join`'s `SetSession`.
    pub(crate) optimizer_enable_naaj: bool,
    /// Go `SessionVars.LimitPushDownThreshold`, maintained by `tidb_opt_limit_push_down_threshold`'s `SetSession`.
    pub(crate) limit_push_down_threshold: u64,
    /// Go `SessionVars.ReadStaleness`, maintained by `tidb_read_staleness`'s `SetSession`.
    pub(crate) read_staleness: i64,
    /// Go `SessionVars.TxnMode`, maintained by `tidb_txn_mode`'s `SetSession`.
    pub(crate) txn_mode: tidb_vardef::txn_mode::SessionTxnMode,
    /// Go `SessionVars.RetryLimit`, maintained by `tidb_retry_limit`'s `SetSession`.
    pub(crate) retry_limit: i64,
    /// Go `SessionVars.BatchInsert`, maintained by `tidb_batch_insert`'s `SetSession`.
    pub(crate) batch_insert: bool,
    /// Go `SessionVars.CDCWriteSource`, maintained by `tidb_cdc_write_source`'s `SetSession`.
    pub(crate) cdc_write_source: u64,
    /// Go `SessionVars.lowResolutionTSO`, maintained by `tidb_low_resolution_tso`'s `SetSession`.
    pub(crate) low_resolution_tso: bool,
    /// Go `SessionVars.ReadConsistency == ReadConsistencyWeak`, maintained by `tidb_read_consistency`'s `SetSession`.
    pub(crate) read_consistency_weak: bool,
    /// Go `SessionVars.PlanCacheStrategy == TiDBPlanCacheStrategyHintOnly`, maintained by `tidb_plan_cache_strategy`'s `SetSession`.
    pub(crate) plan_cache_strategy_hint_only: bool,
    /// Go `SessionVars.UsePlanBaselines`, maintained by `tidb_use_plan_baselines`'s `SetSession`.
    pub(crate) use_plan_baselines: bool,
    /// Go `SessionVars.ForeignKeyCheckInSharedLock`, maintained by `tidb_foreign_key_check_in_shared_lock`'s `SetSession`.
    pub(crate) foreign_key_check_in_shared_lock: bool,
    /// Go `SessionVars.AssertionLevel`, maintained by `tidb_txn_assertion_level`'s `SetSession`.
    pub(crate) assertion_level: crate::varsutil::AssertionLevel,
    /// Go `SessionVars.IdleTransactionTimeout` (seconds, 0 unset), maintained by `tidb_idle_transaction_timeout`'s `SetSession`.
    pub(crate) idle_transaction_timeout: i64,
    /// Go `SessionVars.IndexLookUpPushDownPolicy`, maintained by `tidb_index_lookup_pushdown_policy`'s `SetSession`.
    pub(crate) index_lookup_push_down_policy: String,
    /// Go `SessionVars.TiDBOptJoinReorderThroughProj`, maintained by `tidb_opt_join_reorder_through_proj`'s `SetSession`.
    pub(crate) tidb_opt_join_reorder_through_proj: bool,
    /// Go `SessionVars.TiDBOptJoinReorderThroughSel`, maintained by `tidb_opt_join_reorder_through_sel`'s `SetSession`.
    pub(crate) tidb_opt_join_reorder_through_sel: bool,
    /// Go `SessionVars.EnableOuterJoinReorder`, maintained by `tidb_enable_outer_join_reorder`'s `SetSession`.
    pub(crate) enable_outer_join_reorder: bool,
    /// Go `SessionVars.enableIndexMerge`, maintained by `tidb_enable_index_merge`'s `SetSession`.
    pub(crate) enable_index_merge: bool,
    /// Go `SessionVars.SkipMissingPartitionStats`, maintained by `tidb_skip_missing_partition_stats`'s `SetSession`.
    pub(crate) skip_missing_partition_stats: bool,
    /// Go `SessionVars.OptimizerEnableNewOnlyFullGroupByCheck`, maintained by `tidb_enable_new_only_full_group_by_check`'s `SetSession`.
    pub(crate) optimizer_enable_new_only_full_group_by_check: bool,
    /// Go `SessionVars.EnableAutoIncrementInGenerated`, maintained by `tidb_enable_auto_increment_in_generated`'s `SetSession`.
    pub(crate) enable_auto_increment_in_generated: bool,
    /// Go `SessionVars.PrimaryKeyRequired`, maintained by `sql_require_primary_key`'s `SetSession`.
    pub(crate) primary_key_required: bool,
    /// Go `SessionVars.TMPTableSize`, maintained by `tidb_tmp_table_max_size`'s `SetSession`.
    pub(crate) tmp_table_size: i64,
    /// Go `SessionVars.RemoveOrderbyInSubquery`, maintained by `tidb_remove_orderby_in_subquery`'s `SetSession`.
    pub(crate) remove_orderby_in_subquery: bool,
    /// Go `SessionVars.AnalyzeVersion`, maintained by `tidb_analyze_version`'s `SetSession`.
    pub(crate) analyze_version: i64,
    /// Go `SessionVars.EnabledRateLimitAction`, maintained by `tidb_enable_rate_limit_action`'s `SetSession`.
    pub(crate) enabled_rate_limit_action: bool,
    /// Go `SessionVars.LockWaitTimeout`, maintained by `innodb_lock_wait_timeout`'s `SetSession`.
    pub(crate) lock_wait_timeout: u64,
    /// Go `SessionVars.ReplicaClosestReadThreshold`, maintained by `tidb_adaptive_closest_read_threshold`'s `SetSession`.
    pub(crate) replica_closest_read_threshold: i64,
    /// Go `SessionVars.LoadBasedReplicaReadThreshold`, maintained by `tidb_load_based_replica_read_threshold`'s `SetSession`.
    pub(crate) load_based_replica_read_threshold: i64,
    /// Go `SessionVars.TiKVClientReadTimeout`, maintained by `tikv_client_read_timeout`'s `SetSession`.
    pub(crate) tikv_client_read_timeout: u64,
    /// Go `SessionVars.IsolationReadEngines`, maintained by `tidb_isolation_read_engines`'s `SetSession`.
    pub(crate) isolation_read_engines: String,
    /// Go `SessionVars.InitChunkSize`, maintained by `tidb_init_chunk_size`'s `SetSession`.
    pub(crate) init_chunk_size: usize,
    /// Go `SessionVars.MaxChunkSize`, maintained by `tidb_max_chunk_size`'s `SetSession`.
    pub(crate) max_chunk_size: usize,
    /// Go `SessionVars.MetricSchemaStep`, maintained by `tidb_metric_query_step`'s `SetSession`.
    pub(crate) metric_schema_step: i64,
    /// Go `SessionVars.MetricSchemaRangeDuration`, maintained by `tidb_metric_query_range_duration`'s `SetSession`.
    pub(crate) metric_schema_range_duration: i64,
    /// Go `SessionVars.MemoryDebugModeMinHeapInUse`, maintained by `tidb_memory_debug_mode_min_heap_inuse`'s `SetSession`.
    pub(crate) memory_debug_mode_min_heap_in_use: i64,
    /// Go `SessionVars.MemoryDebugModeAlarmRatio`, maintained by `tidb_memory_debug_mode_alarm_ratio`'s `SetSession`.
    pub(crate) memory_debug_mode_alarm_ratio: i64,
    /// Go `SessionVars.EnableParallelApply`, maintained by `tidb_enable_parallel_apply`'s `SetSession`.
    pub(crate) enable_parallel_apply: bool,
    /// Go `SessionVars.AllowDeriveTopN`, maintained by `tidb_opt_derive_topn`'s `SetSession`.
    pub(crate) allow_derive_topn: bool,
    /// Go `SessionVars.MemQuotaApplyCache`, maintained by `tidb_mem_quota_apply_cache`'s `SetSession`.
    pub(crate) mem_quota_apply_cache: i64,
    /// Go `SessionVars.ExecutorConcurrency`, maintained by `tidb_executor_concurrency`'s `SetSession`.
    pub(crate) executor_concurrency: usize,
    /// Go `SessionVars.PipelinedDMLConfig`, maintained by `tidb_pipelined_dml_resource_policy`'s `SetSession`.
    pub(crate) pipelined_dml_config: crate::session_vars::PipelinedDmlConfig,
    /// Go `SessionVars.hashAggPartialConcurrency`, maintained by `tidb_hashagg_partial_concurrency`'s `SetSession`.
    pub(crate) hash_agg_partial_concurrency: i64,
    /// Go `SessionVars.hashAggFinalConcurrency`, maintained by `tidb_hashagg_final_concurrency`'s `SetSession`.
    pub(crate) hash_agg_final_concurrency: i64,
    /// Go `SessionVars.DDLReorgPriority`, maintained by `tidb_ddl_reorg_priority`'s `SetSession`.
    pub(crate) ddl_reorg_priority: i32,
    /// Go `SessionVars.MemArbitrator.WaitAverse`, maintained by `tidb_mem_arbitrator_wait_averse`'s `SetSession`.
    pub(crate) mem_arbitrator_wait_averse: Option<bool>,
    /// Go `SessionVars.MemArbitrator.QueryReserved`, maintained by `tidb_mem_arbitrator_query_reserved`'s `SetSession`.
    pub(crate) mem_arbitrator_query_reserved: i64,
    /// Go `SessionVars.cachedStmtCtx` (`pkg/sessionctx/variable/session.go:1548`):
    /// per-session 2-slot `StmtContext` reuse cache owned by the session.
    cached_stmt_ctx: CachedStmtCtxCell,
}

/// Type-erased holder for Go `SessionVars.cachedStmtCtx` so `tidb-variable`
/// owns the per-session slot without depending on `tidb-sessionctx`.
#[derive(Default)]
struct CachedStmtCtxCell(std::sync::OnceLock<Arc<dyn std::any::Any + Send + Sync>>);

impl Clone for CachedStmtCtxCell {
    fn clone(&self) -> Self {
        Self::default()
    }
}

impl std::fmt::Debug for CachedStmtCtxCell {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CachedStmtCtxCell").finish_non_exhaustive()
    }
}

/// Go `GetSessionOrGlobalSystemVar`'s lazy population of `s.systems` for a
/// `SkipInit` variable, keyed by registry index. Reads go through `&self`,
/// so the first value read is recorded behind a lock.
#[derive(Debug, Default)]
struct FirstReadGlobals(Mutex<HashMap<usize, String>>);

impl Clone for FirstReadGlobals {
    fn clone(&self) -> Self {
        Self(Mutex::new(
            self.0
                .lock()
                .expect("first-read globals lock poisoned")
                .clone(),
        ))
    }
}

/// Go `timeutil.ParseTimeZone` of the validated `time_zone` text; SYSTEM is
/// the process-wide `SystemLocation`.
fn resolve_session_time_zone_value(written: &str) -> tidb_datatype::SessionTimeZone {
    tidb_timeutil::parse_time_zone(written).unwrap_or_else(|_| tidb_timeutil::system_location()).into()
}

/// Go `crypto/tls.ConnectionState`, the fields TiDB reads.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct TlsConnectionState {
    /// Go `Version`.
    pub version: u16,
    /// Go `CipherSuite`.
    pub cipher_suite: u16,
    /// Go `PeerCertificates`, represented by each certificate's DER `Raw` bytes.
    pub peer_certificates: Vec<Vec<u8>>,
}

/// Go `NewSessionVars`' `systems`: only `character_set_connection` and
/// `collation_connection`, at `charset.GetDefaultCharsetAndCollate()` -- two
/// `skipInit` variables a session reads (the parser's connection charset)
/// before anything loads the global tier.
fn new_session_systems() -> HashMap<String, String> {
    let (charset, collation) = tidb_charset::charset::get_default_charset_and_collate();
    HashMap::from([
        ("character_set_connection".to_owned(), charset.to_owned()),
        ("collation_connection".to_owned(), collation.to_owned()),
    ])
}

/// The variables whose `SessionVars` field `NewSessionVars` leaves at Go's
/// zero value, with that value as text; see
/// [`SessionVars::mark_common_global_loaded`], which sets the ones whose
/// zero no text spells.
const UNLOADED_SESSION_VARS: &[(&str, &str)] = &[
    ("tidb_analyze_partition_concurrency", "0"),
    ("tidb_analyze_skip_column_types", ""),
    ("tidb_batch_pending_tiflash_count", "0"),
    ("tidb_constraint_check_in_place_pessimistic", "OFF"),
    ("tidb_enable_chunk_rpc", "OFF"),
    ("tidb_enable_exchange_partition", "OFF"),
    ("tidb_enable_fast_table_check", "OFF"),
    ("tidb_enable_inl_join_inner_multi_pattern", "OFF"),
    ("tidb_enable_non_prepared_plan_cache_for_dml", "OFF"),
    ("tidb_enable_paging", "OFF"),
    ("tidb_enable_parallel_hashagg_spill", "OFF"),
    ("tidb_enable_pipelined_window_function", "OFF"),
    ("tidb_enable_plan_cache_for_param_limit", "OFF"),
    ("tidb_enable_plan_cache_for_subquery", "OFF"),
    ("tidb_enable_plan_replayer_capture", "OFF"),
    ("tidb_enable_strict_double_type_check", "OFF"),
    ("tidb_enable_strict_not_null_check", "OFF"),
    ("tidb_lock_unchanged_keys", "OFF"),
    ("tidb_opt_advanced_join_hint", "OFF"),
    ("tidb_opt_prefix_index_single_scan", "OFF"),
    ("tidb_opt_range_max_count", "0"),
    ("tidb_opt_range_max_size", "0"),
    ("tidb_plan_cache_invalidation_on_fresh_stats", "OFF"),
    ("tidb_plan_cache_max_plan_size", "0"),
    ("tidb_plan_cache_skip_stats_on_binding", "OFF"),
    ("tidb_runtime_filter_mode", "OFF"),
    ("tidb_store_batch_size", "0"),
    ("tidb_track_aggregate_memory_usage", "OFF"),
];

/// What [`SessionVars::save_snapshot_state`] keeps.
#[derive(Debug)]
pub struct SnapshotState {
    text: Option<String>,
    snapshot_ts: u64,
    /// The pending timestamp and whether a transaction used it.
    txn_read_ts: (u64, bool),
}

impl Default for SessionVars {
    fn default() -> Self {
        Self {
            stmt_warnings: Vec::new(),
            last_txn_info: LastTxnInfo::default(),
            last_commit_ts: 0,
            last_plan_replayer_token: String::new(),
            in_plan_replayer: false,
            plan_replayer_finished_task_key: std::collections::HashSet::new(),
            last_query_info: tidb_sessionstates::QueryInfo::default(),
            last_ddl_info: tidb_sessionstates::LastDDLInfo::default(),
            resource_group: "default".to_owned(),
            restricted_sql: false,
            in_mview_maintenance: false,
            internal_sql_scan_user_table: false,
            ttl_job_id: String::new(),
            request_source_type: std::borrow::Cow::Borrowed(""),
            disk_full_opt: tikv_client::proto::kvrpcpb::DiskFullOpt::NotAllowedOnFull,
            tls_connection_state: None,
            compression_algorithm: tidb_mysql::consts::CompressionNone,
            compression_level: 0,
            keys_examined: 0,
            prepared_statement_id: 0,
            in_multi_stmts: false,
            sys_warning_count: 0,
            current_tso: CurrentTso::default(),
            rng: Arc::new(tidb_mathutil::MysqlRng::new_with_time()),
            stmt_type_is_set: false,
            stmt_type_is_do: false,
            sys_error_count: 0,
            user: None,
            connection_info: None,
            active_roles: std::sync::Arc::default(),
            connection_id: None,
            client_capability: 0,
            enable_row_level_checksum: tidb_vardef::ENABLE_ROW_LEVEL_CHECKSUM
                .load(std::sync::atomic::Ordering::SeqCst),
            last_insert_id: 0,
            in_set_session_states_stmt: false,
            statement_insert_id: 0,
            prev_row_count: 0,
            last_found_rows: 0,
            current_db_changed: false,
            prev_stmt_text: PrevStmtText::default(),
            found_in_plan_cache: false,
            prev_found_in_plan_cache: false,
            pre_use_chunk_alloc: tidb_vardef::defaults::DEF_TIDB_USE_ALLOC,
            current_db: String::new(),
            sandbox_mode: false,
            found_in_binding: false,
            prev_found_in_binding: false,
            systems: new_session_systems(),
            autocommit: true,
            enable_ddl_analyze_exec_opt: false,
            sql_mode: tidb_mysql::get_sql_mode(tidb_mysql::DefaultSQLMode)
                .expect("the compiled default SQL mode is valid"),
            max_allowed_packet: 64 << 20,
            in_txn: false,
            explicit_request_source_type: String::new(),
            scatter_region: tidb_vardef::defaults::DEF_TIDB_SCATTER_REGION.to_owned(),
            enable_plan_replayed_continues_capture: false,
            enable_plan_replayer_capture: tidb_vardef::defaults::DEF_TIDB_ENABLE_PLAN_REPLAYER_CAPTURE,
            group_concat_max_len: tidb_vardef::defaults::DEF_GROUP_CONCAT_MAX_LEN,
            default_collation_for_utf8mb4: crate::vars_typed::registry_default_collation_for_utf8mb4(),
            allow_write_row_id: crate::vars_typed::registry_allow_write_row_id(),
            enable_stable_result_mode: crate::vars_typed::registry_enable_stable_result_mode(),
            sysdate_is_now: crate::vars_typed::registry_sysdate_is_now(),
            skip_ascii_check: crate::vars_typed::registry_skip_ascii_check(),
            skip_utf8_check: crate::vars_typed::registry_skip_utf8_check(),
            allow_auto_rand_explicit_insert: crate::vars_typed::registry_allow_auto_rand_explicit_insert(),
            shard_allocate_step: crate::vars_typed::registry_shard_allocate_step(),
            enable_no_backslash_escapes_in_like: crate::vars_typed::registry_enable_no_backslash_escapes_in_like(),
            div_precision_increment: crate::vars_typed::registry_div_precision_increment(),
            windowing_use_high_precision: crate::vars_typed::registry_windowing_use_high_precision(),
            enable_pipelined_window_exec: crate::vars_typed::registry_enable_pipelined_window_exec(),
            cte_max_recursion_depth: crate::vars_typed::registry_cte_max_recursion_depth(),
            tidb_opt_join_reorder_threshold: crate::vars_typed::registry_tidb_opt_join_reorder_threshold(),
            default_str_match_selectivity: crate::vars_typed::registry_default_str_match_selectivity(),
            enable_pseudo_for_outdated_stats: crate::vars_typed::registry_enable_pseudo_for_outdated_stats(),
            stats_load_sync_wait: crate::vars_typed::registry_stats_load_sync_wait(),
            opt_index_prune_threshold: crate::vars_typed::registry_opt_index_prune_threshold(),
            range_max_size: crate::vars_typed::registry_range_max_size(),
            range_max_count: tidb_vardef::defaults::DEF_TIDB_OPT_RANGE_MAX_COUNT,
            opt_prefix_index_single_scan: crate::vars_typed::registry_opt_prefix_index_single_scan(),
            allow_prefer_range_scan: crate::vars_typed::registry_allow_prefer_range_scan(),
            optimizer_use_invisible_indexes: crate::vars_typed::registry_optimizer_use_invisible_indexes(),
            always_keep_join_key: crate::vars_typed::registry_always_keep_join_key(),
            allow_agg_push_down: crate::vars_typed::registry_allow_agg_push_down(),
            enable_3_stage_distinct_agg: crate::vars_typed::registry_enable_3_stage_distinct_agg(),
            enable_3_stage_multi_distinct_agg: crate::vars_typed::registry_enable_3_stage_multi_distinct_agg(),
            tiflash_pre_agg_mode: crate::vars_typed::registry_tiflash_pre_agg_mode(),
            opt_partial_ordered_index_for_topn: crate::vars_typed::registry_opt_partial_ordered_index_for_topn(),
            enable_unsafe_substitute: crate::vars_typed::registry_enable_unsafe_substitute(),
            enable_force_inline_cte: crate::vars_typed::registry_enable_force_inline_cte(),
            enable_mpp_shared_cte_execution: crate::vars_typed::registry_enable_mpp_shared_cte_execution(),
            enable_advanced_join_hint: crate::vars_typed::registry_enable_advanced_join_hint(),
            enable_semi_join_rewrite: crate::vars_typed::registry_enable_semi_join_rewrite(),
            enable_alternative_logical_plans: crate::vars_typed::registry_enable_alternative_logical_plans(),
            explain_non_evaled_sub_query: crate::vars_typed::registry_explain_non_evaled_sub_query(),
            set_allow_in_subq_to_join_and_agg: crate::vars_typed::registry_set_allow_in_subq_to_join_and_agg(),
            enable_no_decorrelate_in_select: crate::vars_typed::registry_enable_no_decorrelate_in_select(),
            enable_skip_scan: tidb_vardef::defaults::DEF_OPT_ENABLE_SKIP_SCAN,
            enable_skew_distinct_agg: crate::vars_typed::registry_enable_skew_distinct_agg(),
            enable_advanced_join_reorder: crate::vars_typed::registry_enable_advanced_join_reorder(),
            constraint_check_in_place: crate::vars_typed::registry_constraint_check_in_place(),
            opt_ordering_idx_sel_ratio: crate::vars_typed::registry_opt_ordering_idx_sel_ratio(),
            cartesian_join_order_threshold: crate::vars_typed::registry_cartesian_join_order_threshold(),
            index_join_max_scan_rows_ratio: crate::vars_typed::registry_index_join_max_scan_rows_ratio(),
            opt_ordering_idx_sel_thresh: crate::vars_typed::registry_opt_ordering_idx_sel_thresh(),
            allow_projection_push_down: crate::vars_typed::registry_allow_projection_push_down(),
            allow_distinct_agg_push_down: crate::vars_typed::registry_allow_distinct_agg_push_down(),
            enable_cascades_planner: crate::vars_typed::registry_enable_cascades_planner(),
            enable_hash_join: crate::vars_typed::registry_enable_hash_join(),
            optimizer_enable_naaj: crate::vars_typed::registry_optimizer_enable_naaj(),
            limit_push_down_threshold: crate::vars_typed::registry_limit_push_down_threshold(),
            read_staleness: crate::vars_typed::registry_read_staleness(),
            index_lookup_push_down_policy: crate::vars_typed::registry_index_lookup_push_down_policy(),
            tidb_opt_join_reorder_through_proj: crate::vars_typed::registry_tidb_opt_join_reorder_through_proj(),
            tidb_opt_join_reorder_through_sel: crate::vars_typed::registry_tidb_opt_join_reorder_through_sel(),
            enable_outer_join_reorder: crate::vars_typed::registry_enable_outer_join_reorder(),
            enable_index_merge: crate::vars_typed::registry_enable_index_merge(),
            skip_missing_partition_stats: crate::vars_typed::registry_skip_missing_partition_stats(),
            optimizer_enable_new_only_full_group_by_check: crate::vars_typed::registry_optimizer_enable_new_only_full_group_by_check(),
            enable_auto_increment_in_generated: crate::vars_typed::registry_enable_auto_increment_in_generated(),
            primary_key_required: crate::vars_typed::registry_primary_key_required(),
            tmp_table_size: crate::vars_typed::registry_tmp_table_size(),
            remove_orderby_in_subquery: crate::vars_typed::registry_remove_orderby_in_subquery(),
            analyze_version: crate::vars_typed::registry_analyze_version(),
            enabled_rate_limit_action: crate::vars_typed::registry_enabled_rate_limit_action(),
            lock_wait_timeout: crate::vars_typed::registry_lock_wait_timeout(),
            replica_closest_read_threshold: crate::vars_typed::registry_replica_closest_read_threshold(),
            load_based_replica_read_threshold: crate::vars_typed::registry_load_based_replica_read_threshold(),
            tikv_client_read_timeout: crate::vars_typed::registry_tikv_client_read_timeout(),
            isolation_read_engines: crate::vars_typed::registry_isolation_read_engines(),
            init_chunk_size: crate::vars_typed::registry_init_chunk_size(),
            max_chunk_size: crate::vars_typed::registry_max_chunk_size(),
            metric_schema_step: crate::vars_typed::registry_metric_schema_step(),
            metric_schema_range_duration: crate::vars_typed::registry_metric_schema_range_duration(),
            memory_debug_mode_min_heap_in_use: 0,
            memory_debug_mode_alarm_ratio: 0,
            enable_parallel_apply: crate::vars_typed::registry_enable_parallel_apply(),
            allow_derive_topn: crate::vars_typed::registry_allow_derive_topn(),
            mem_quota_apply_cache: crate::vars_typed::registry_mem_quota_apply_cache(),
            executor_concurrency: crate::vars_typed::registry_executor_concurrency(),
            pipelined_dml_config: crate::vars_typed::registry_pipelined_dml_config(),
            hash_agg_partial_concurrency: crate::vars_typed::registry_hash_agg_partial_concurrency(),
            hash_agg_final_concurrency: crate::vars_typed::registry_hash_agg_final_concurrency(),
            ddl_reorg_priority: crate::vars_typed::registry_ddl_reorg_priority(),
            mem_arbitrator_wait_averse: crate::vars_typed::registry_mem_arbitrator_wait_averse(),
            mem_arbitrator_query_reserved: crate::vars_typed::registry_mem_arbitrator_query_reserved(),
            partition_prune_mode: tidb_vardef::defaults::DEF_TIDB_PARTITION_PRUNE_MODE.to_owned(),
            enable_inl_join_inner_multi_pattern: tidb_vardef::defaults::DEF_TIDB_ENABLE_INL_JOIN_MULTI_PATTERN,
            tiflash_replica_read: tidb_tiflash::get_tiflash_replica_read_by_str(
                tidb_vardef::defaults::DEF_TIFLASH_REPLICA_READ,
            ),
            session_alias: String::new(),
            slow_log_rules: String::new(),
            max_keys_read: 0,
            max_execution_time: 0,
            dml_max_execution_time: 0,
            foreign_key_checks: tidb_vardef::defaults::DEF_TIDB_FOREIGN_KEY_CHECKS,
            enable_shared_lock_upgrade: tidb_vardef::defaults::DEF_TIDB_ENABLE_SHARED_LOCK_UPGRADE,
            rc_write_check_ts: crate::vars_typed::registry_opt_on("tidb_rc_write_check_ts"),
            guarantee_linearizability: crate::vars_typed::registry_opt_on("tidb_guarantee_linearizability"),
            enable_reuse_chunk: crate::vars_typed::registry_opt_on("tidb_enable_reuse_chunk"),
            enable_external_ts_read: crate::vars_typed::registry_opt_on("tidb_enable_external_ts_read"),
            store_batch_size: crate::vars_typed::registry_store_batch_size(),
            constraint_check_in_place_pessimistic: crate::vars_typed::registry_opt_on(
                "tidb_constraint_check_in_place_pessimistic",
            ),
            in_non_transactional_dml: false,
            time_zone: resolve_session_time_zone_value("SYSTEM"),
            snapshot_ts: 0,
            txn_read_ts: 0,
            txn_read_ts_used: false,
            txn_isolation_level_one_shot: (TxnIsolationLevelOneShotState::Def, String::new()),
            select_limit: u64::MAX,
            selectivity_factor: tidb_vardef::defaults::DEF_OPT_SELECTIVITY_FACTOR,
            multi_statement_mode: 0,
            enable_prepared_plan_cache: tidb_vardef::defaults::DEF_TIDB_ENABLE_PREP_PLAN_CACHE,
            shared_lock_promotion: tidb_vardef::defaults::DEF_TIDB_ENABLE_SHARED_LOCK_PROMOTION,
            enable_window_function: tidb_vardef::defaults::DEF_ENABLE_WINDOW_FUNCTION,
            enable_mview: tidb_vardef::defaults::DEF_TIDB_MVIEW_ENABLE,
            enable_full_outer_join: tidb_vardef::defaults::DEF_TIDB_ENABLE_FULL_OUTER_JOIN,
            enable_redact_log: tidb_vardef::defaults::DEF_TIDB_REDACT_LOG.to_owned(),
            slow_txn_threshold: tidb_logutil::DEFAULT_SLOW_TXN_THRESHOLD,
            ti_flash_max_bytes_before_ext_join:
                tidb_vardef::defaults::DEF_TIFLASH_MAX_BYTES_BEFORE_EXTERNAL_JOIN,
            ti_flash_max_bytes_before_ext_agg:
                tidb_vardef::defaults::DEF_TIFLASH_MAX_BYTES_BEFORE_EXTERNAL_GROUP_BY,
            ti_flash_max_bytes_before_ext_sort:
                tidb_vardef::defaults::DEF_TIFLASH_MAX_BYTES_BEFORE_EXTERNAL_SORT,
            ti_flash_mem_quota_query_per_node:
                tidb_vardef::defaults::DEF_TIFLASH_MEM_QUOTA_QUERY_PER_NODE,
            mem_quota_query: tidb_vardef::defaults::DEF_TIDB_MEM_QUOTA_QUERY,
            cop_tiflash_concurrency_factor: tidb_vardef::defaults::DEF_OPT_TIFLASH_CONCURRENCY_FACTOR,
            ti_flash_query_spill_ratio: tidb_vardef::defaults::DEF_TIFLASH_QUERY_SPILL_RATIO,
            pessimistic_transaction_fair_locking: false,
            bulk_dml_enabled: false,
            replica_read: tidb_kv::ReplicaReadType::Leader,
            analyze_store_batch_size: tidb_vardef::defaults::DEF_TIDB_ANALYZE_STORE_BATCH_SIZE,
            query_cop_store_limit: tidb_vardef::defaults::DEF_TIDB_QUERY_COP_STORE_LIMIT,
            txn_mode: crate::vars_typed::registry_txn_mode(),
            retry_limit: crate::vars_typed::registry_retry_limit(),
            batch_insert: crate::vars_typed::registry_batch_insert(),
            cdc_write_source: 0,
            before_set_var_hint: None,
            prepared_charset_info: None,
            low_resolution_tso: crate::vars_typed::registry_low_resolution_tso(),
            read_consistency_weak: crate::vars_typed::registry_read_consistency_weak(),
            plan_cache_strategy_hint_only: crate::vars_typed::registry_plan_cache_strategy_hint_only(),
            use_plan_baselines: crate::vars_typed::registry_use_plan_baselines(),
            foreign_key_check_in_shared_lock: crate::vars_typed::registry_foreign_key_check_in_shared_lock(),
            assertion_level: crate::vars_typed::registry_assertion_level(),
            idle_transaction_timeout: crate::vars_typed::registry_idle_transaction_timeout(),
            generation: 0,
            optimizer_fix_control: OptimizerFixControl::default(),
            session_resolved: ResolvedGlobals::default(),
            globals: None,
            vardef: None,
            common_global_loaded: false,
            first_read_globals: FirstReadGlobals::default(),
            prepared_stmt_entries: 0,
            cached_stmt_ctx: CachedStmtCtxCell::default(),
        }
    }
}

/// Go `variable.PreparedStmtCount`: the prepared statements every session of
/// this process holds, which `max_prepared_stmt_count` bounds.
pub static PREPARED_STMT_COUNT: std::sync::atomic::AtomicI64 = std::sync::atomic::AtomicI64::new(0);

/// An isolation level's name, without a copy for Go's four levels
/// (`ast.ReadCommitted` and its siblings): a transaction keeps it.
fn static_isolation_name(level: &str) -> Cow<'static, str> {
    ["REPEATABLE-READ", "READ-COMMITTED", "READ-UNCOMMITTED", "SERIALIZABLE"]
        .into_iter()
        .find(|name| *name == level)
        .map_or_else(|| Cow::Owned(level.to_owned()), Cow::Borrowed)
}

impl SessionVars {
    /// Returns this session's cached statement-context pool (Go
    /// `SessionVars.cachedStmtCtx`), initializing it once on first use.
    pub fn get_or_init_cached_stmt_ctx<T: Send + Sync + 'static>(
        &self,
        init: impl FnOnce() -> T,
    ) -> &T {
        let cell = self.cached_stmt_ctx.0.get_or_init(|| Arc::new(init()));
        cell.downcast_ref::<T>()
            .expect("SessionVars cached_stmt_ctx initialized with mismatched type")
    }

    /// Go `SessionVars.AddPreparedStmt`: one more prepared statement, refused
    /// with `ErrMaxPreparedStmtCountReached` when it would pass the GLOBAL
    /// `max_prepared_stmt_count` (-1: unbounded).
    ///
    /// # Errors
    ///
    /// `ErrMaxPreparedStmtCountReached`.
    pub fn add_prepared_stmt(&mut self) -> Result<(), tidb_terror::TerrorError> {
        use std::sync::atomic::Ordering;
        let max = self
            .globals
            .as_ref()
            .and_then(|globals| globals.get("max_prepared_stmt_count").ok())
            .and_then(|value| value.parse::<i64>().ok())
            .unwrap_or(tidb_vardef::defaults::DEF_MAX_PREPARED_STMT_COUNT);
        let count = PREPARED_STMT_COUNT.fetch_add(1, Ordering::SeqCst) + 1;
        if max >= 0 && count > max {
            PREPARED_STMT_COUNT.fetch_sub(1, Ordering::SeqCst);
            return Err(crate::variable_errors::ERR_MAX_PREPARED_STMT_COUNT_REACHED
                .gen_with_stack_by_args(&[max.into()]));
        }
        tidb_metrics::server::PREPARED_STMTS.set(count);
        self.prepared_stmt_entries += 1;
        Ok(())
    }

    /// Go `SessionVars.RemovePreparedStmt` for a statement this session held.
    pub fn remove_prepared_stmt(&mut self) {
        if self.prepared_stmt_entries > 0 {
            self.prepared_stmt_entries -= 1;
            let before = PREPARED_STMT_COUNT.fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
            tidb_metrics::server::PREPARED_STMTS.set(before - 1);
        }
    }

    /// Go `SessionVars.WithdrawAllPreparedStmt`, at session close.
    pub fn withdraw_all_prepared_stmt(&mut self) {
        let entries = std::mem::take(&mut self.prepared_stmt_entries);
        if entries == 0 {
            return;
        }
        let before = PREPARED_STMT_COUNT.fetch_sub(entries, std::sync::atomic::Ordering::SeqCst);
        tidb_metrics::server::PREPARED_STMTS.set(before - entries);
    }

    /// Go `GetSession`'s `tidb_last_txn_info` getter.
    pub fn last_txn_info_value(&self) -> String {
        self.last_txn_info.get()
    }

    /// Go `GetSession`'s `tidb_last_query_info` getter:
    /// `json.Marshal(s.LastQueryInfo)`.
    pub fn last_query_info_value(&self) -> String {
        tidb_stringutil::go_json_marshal(&self.last_query_info)
    }

    /// Go `GetSession`'s `tidb_last_ddl_info` getter:
    /// `json.Marshal(s.LastDDLInfo)`.
    pub fn last_ddl_info_value(&self) -> String {
        tidb_stringutil::go_json_marshal(&self.last_ddl_info)
    }

    /// Restore only Go's typed SnapshotTS after failed storage/schema validation.
    /// SetExecutor leaves the system-variable string as assigned.
    pub fn restore_snapshot_ts(&mut self, ts: u64) {
        self.snapshot_ts = ts;
    }

    /// Go `SaveSnapshotState`: `tidb_snapshot` and any pending `tx_read_ts`,
    /// for [`Self::restore_snapshot_state`] after a temporary snapshot
    /// override.
    #[must_use]
    pub fn save_snapshot_state(&self) -> SnapshotState {
        SnapshotState {
            text: self.systems.get(tidb_vardef::tidb_vars::TIDB_SNAPSHOT).cloned(),
            snapshot_ts: self.snapshot_ts,
            txn_read_ts: (self.txn_read_ts, self.txn_read_ts_used),
        }
    }

    /// The function Go `SaveSnapshotState` returns.
    pub fn restore_snapshot_state(&mut self, state: SnapshotState) {
        let name = tidb_vardef::tidb_vars::TIDB_SNAPSHOT;
        match state.text {
            Some(text) => self.systems.insert(name.to_owned(), text),
            None => self.systems.remove(name),
        };
        self.note_system_change(name);
        self.snapshot_ts = state.snapshot_ts;
        (self.txn_read_ts, self.txn_read_ts_used) = state.txn_read_ts;
        self.generation += 1;
    }

    /// Go TxnReadTS: one selection, consumed when the selected transaction ends.
    pub fn txn_read_ts(&self) -> u64 {
        self.txn_read_ts
    }

    pub fn set_txn_read_ts(&mut self, ts: u64) {
        self.txn_read_ts = ts;
        self.txn_read_ts_used = false;
    }

    pub fn use_txn_read_ts(&mut self) -> u64 {
        self.txn_read_ts_used = true;
        self.txn_read_ts
    }

    pub fn cleanup_txn_read_ts(&mut self) -> bool {
        if self.txn_read_ts_used && self.txn_read_ts != 0 {
            self.set_txn_read_ts(0);
            return true;
        }
        false
    }

    /// Go `SessionVars.IsolationLevelForNewTxn`: the level a transaction
    /// entered now runs at -- a `SET TRANSACTION ISOLATION LEVEL` level
    /// (just set inside a transaction, or waiting outside one), else
    /// `transaction_isolation`.
    pub fn isolation_level_for_new_txn(&self, in_txn: bool) -> Cow<'static, str> {
        let (state, value) = &self.txn_isolation_level_one_shot;
        let pending = if in_txn {
            TxnIsolationLevelOneShotState::Set
        } else {
            TxnIsolationLevelOneShotState::Use
        };
        if *state == pending && !value.is_empty() {
            return static_isolation_name(value);
        }
        static IDX: crate::sysvar::StaticSysVarIndex =
            crate::sysvar::StaticSysVarIndex::new("transaction_isolation");
        self.system_value_at(IDX.get()).map_or(Cow::Borrowed(""), |value| static_isolation_name(&value))
    }

    /// The `SET TRANSACTION ISOLATION LEVEL` level Go `IsIsolation` adopts
    /// for a transaction context that has none yet (`oneShotUse`).
    pub fn txn_isolation_level_one_shot_in_use(&self) -> Option<&str> {
        let (state, value) = &self.txn_isolation_level_one_shot;
        (*state == TxnIsolationLevelOneShotState::Use && !value.is_empty())
            .then_some(value.as_str())
    }

    /// Go `SetTxnIsolationLevelOneShotStateForNextTxn`, run by every
    /// `CommitTxn` (`doCommitWithRetry`): a level set by `SET TRANSACTION`
    /// waits for the next transaction, and that transaction's end clears it.
    pub fn set_txn_isolation_level_one_shot_state_for_next_txn(&mut self) {
        let one_shot = &mut self.txn_isolation_level_one_shot;
        match one_shot.0 {
            TxnIsolationLevelOneShotState::Def => {}
            TxnIsolationLevelOneShotState::Set => one_shot.0 = TxnIsolationLevelOneShotState::Use,
            TxnIsolationLevelOneShotState::Use => {
                one_shot.0 = TxnIsolationLevelOneShotState::Def;
                one_shot.1.clear();
            }
        }
    }

    /// The snapshot selected by SET tidb_snapshot; zero clears the pin.
    pub fn snapshot_ts(&self) -> u64 {
        self.snapshot_ts
    }

    /// A session with every variable at its registry default and its own,
    /// unshared global table (used by tests and any standalone session that
    /// has no factory to share one with).
    #[must_use]
    pub fn new() -> Self {
        SessionVars::default()
    }

    /// [`Self::set_global_vars_accessor`] and then
    /// [`Self::load_common_global_variables_if_needed`] at once.
    pub fn seed_from_globals(
        &mut self,
        globals: Arc<dyn crate::GlobalVarAccessor>,
    ) -> Result<(), VarError> {
        self.set_global_vars_accessor(globals);
        self.load_common_global_variables_if_needed()
    }

    /// Go `createSession`'s `sessionVars.GlobalVarsAccessor = s`: the GLOBAL
    /// tier this session reads `@@global.x` from and, at its first statement,
    /// copies its own variables from.
    pub fn set_global_vars_accessor(&mut self, globals: Arc<dyn crate::GlobalVarAccessor>) {
        // A keyspace that owns its vardef values keeps them through any later
        // swap of the accessor (an account statement's scratch table).
        if let Some(vardef) = globals.vardef() {
            self.vardef = Some(vardef);
        }
        self.globals = Some(globals);
        self.first_read_globals = FirstReadGlobals::default();
        self.common_global_loaded = false;
    }

    /// Go `session.loadCommonGlobalVariablesIfNeeded`, run as a statement
    /// starts: once per session, the session's own copy of the global tier --
    /// Go's rule that a session's variables are copied from the global tier
    /// once. A `SET GLOBAL` another session runs AFTER this copy is invisible
    /// to this session's plain `@@x` (only to `@@global.x`), exactly as MySQL
    /// documents. A variable the session already set (the handshake's
    /// character set, an internal session's settings) keeps its value.
    pub fn load_common_global_variables_if_needed(&mut self) -> Result<(), VarError> {
        if self.common_global_loaded {
            return Ok(());
        }
        let Some(globals) = self.globals.clone() else {
            return Ok(());
        };
        self.common_global_loaded = true;
        // Deep copy the sysvar cache's session view (`Domain.GetSessionCache`),
        // which holds every variable `SkipInit` does not exclude -- session
        // scope, not noop, not one of Go's `skipInit` variables -- at its
        // GLOBAL value or, for a session-only variable, its registry value.
        // Each one not already held goes through its `SetSession`
        // (`SetSystemVarWithRelaxedValidation`), which keeps the typed
        // session state, and a charset and its collation, in lockstep.
        for (name, value) in globals.session_cache() {
            if self.systems.contains_key(&name) {
                continue;
            }
            match self.set_system_var_with_relaxed_validation(&name, value) {
                Ok(()) => {}
                // sessionCache is stale; sysvar has likely been unregistered
                Err(error) if error.code == tidb_errno::errcode::ErrUnknownSystemVariable => {}
                Err(error) => return Err(error),
            }
        }
        // when client set Capability Flags CLIENT_INTERACTIVE, init
        // wait_timeout with interactive_timeout
        if self.client_capability & tidb_mysql::consts::ClientInteractive != 0 {
            if let Some(interactive) = self.systems.get("interactive_timeout").cloned() {
                self.set_system_var("wait_timeout", interactive)?;
            }
        }
        self.session_resolved = Self::build_session_image(&self.systems);
        self.generation += 1;
        Ok(())
    }

    /// Go `SessionVars.SetSystemVarWithRelaxedValidation`: the value as
    /// `ValidateWithRelaxedValidation` normalizes it, through the
    /// variable's `SetSession`.
    ///
    /// # Errors
    ///
    /// An unknown variable, or the variable's `SetSession` refusal.
    #[inline(never)] // seldom run: kept out of its hot caller
    pub fn set_system_var_with_relaxed_validation(&mut self, name: &str, value: String) -> Result<(), VarError> {
        let Some(def) = get_sys_var(name) else {
            return Err(tidb_terror::MysqlError::from_terror(
                &crate::variable_errors::ERR_UNKNOWN_SYSTEM_VAR
                    .gen_with_stack_by_args(&[(name.to_ascii_lowercase()).into()]),
            ));
        };
        let value = def.validate_with_relaxed_validation(&value, SCOPE_SESSION);
        self.set_session_from_hook(def.name.to_owned(), value)
    }

























    fn replica_read_from_value(value: Option<&str>) -> tidb_kv::ReplicaReadType {
        match value
        {
            Some(value) if value.eq_ignore_ascii_case("follower") => {
                tidb_kv::ReplicaReadType::Follower
            }
            Some(value) if value.eq_ignore_ascii_case("leader-and-follower") => {
                tidb_kv::ReplicaReadType::Mixed
            }
            Some(value) if value.eq_ignore_ascii_case("closest-replicas") => {
                tidb_kv::ReplicaReadType::Closest
            }
            Some(value) if value.eq_ignore_ascii_case("closest-adaptive") => {
                tidb_kv::ReplicaReadType::ClosestAdaptive
            }
            Some(value) if value.eq_ignore_ascii_case("learner") => {
                tidb_kv::ReplicaReadType::Learner
            }
            Some(value) if value.eq_ignore_ascii_case("prefer-leader") => {
                tidb_kv::ReplicaReadType::PreferLeader
            }
            _ => tidb_kv::ReplicaReadType::Leader,
        }
    }



    /// Go `SessionVars.InTxn`: the `ServerStatusInTrans` bit, which the
    /// session sets as it enters a transaction and clears as it ends one,
    /// and `autocommit`'s `SetSession` clears on the OFF to ON transition.
    #[must_use]
    pub const fn in_txn(&self) -> bool {
        self.in_txn
    }

    /// Go `SessionVars.SetInTxn`.
    pub fn set_in_txn(&mut self, in_txn: bool) {
        self.in_txn = in_txn;
    }

    /// Go `SessionVars.IsAutocommit`, backed by its typed server-status bit.
    #[must_use]
    pub const fn is_autocommit(&self) -> bool {
        self.autocommit
    }

    /// Restore the autocommit status bit separately from the sysvar string, as Go does.
    pub fn restore_autocommit_status(&mut self, status: u32) {
        self.autocommit = status & 2 != 0;
    }

    /// Go `SessionVars.SQLMode`, parsed once when its sysvar changes.
    #[must_use]
    pub const fn sql_mode(&self) -> tidb_mysql::SqlMode {
        self.sql_mode
    }

    /// Go `sessionVars.CommonGlobalLoaded = true` on an internal session: the
    /// global tier is never copied in, so every field `NewSessionVars` leaves
    /// to that copy keeps Go's zero value (`SQLMode` `ModeNone`, `TxnMode`
    /// empty, `EnablePaging` false).
    pub fn mark_common_global_loaded(&mut self) {
        self.common_global_loaded = true;
        self.sql_mode = tidb_mysql::ModeNone;
        self.txn_mode = tidb_vardef::txn_mode::SessionTxnMode::Optimistic;
        self.div_precision_increment = 0;
        self.replica_closest_read_threshold = 0;
        self.load_based_replica_read_threshold = 0;
        self.enable_prepared_plan_cache = false;
        for (name, value) in UNLOADED_SESSION_VARS {
            // A session setting made before this call is the session's own.
            if !self.systems.contains_key(*name) {
                self.set_system_var_without_validation(name, (*value).to_owned())
                    .expect("an unset session variable takes its zero value");
            }
        }
    }

    /// Go `SessionVars.MaxAllowedPacket`, parsed by the sysvar hook when the
    /// session copy changes rather than by each consumer.
    #[must_use]
    pub const fn max_allowed_packet(&self) -> u64 {
        self.max_allowed_packet
    }

    /// Go `SessionVars.ExplicitRequestSourceType`.
    #[must_use]
    pub fn explicit_request_source_type(&self) -> &str {
        &self.explicit_request_source_type
    }

    /// Go `SessionVars.ScatterRegion`.
    #[must_use]
    pub fn scatter_region(&self) -> &str {
        &self.scatter_region
    }

    /// Go `SessionVars.GetSplitRegionTimeout`: `tidb_wait_split_region_timeout`
    /// seconds.
    #[must_use]
    pub fn split_region_timeout(&self) -> std::time::Duration {
        std::time::Duration::from_secs(
            self.system_value(tidb_vardef::tidb_vars::TIDB_WAIT_SPLIT_REGION_TIMEOUT)
                .ok()
                .and_then(|value| value.parse().ok())
                .unwrap_or(tidb_vardef::defaults::DEF_WAIT_SPLIT_REGION_TIMEOUT.unsigned_abs()),
        )
    }

    /// Go `SessionVars.EnablePlanReplayedContinuesCapture`.
    #[must_use]
    pub const fn enable_plan_replayed_continues_capture(&self) -> bool {
        self.enable_plan_replayed_continues_capture
    }

    /// Go `SessionVars.EnablePlanReplayerCapture`.
    #[must_use]
    pub const fn enable_plan_replayer_capture(&self) -> bool {
        self.enable_plan_replayer_capture
    }

    /// Go `SessionVars.GroupConcatMaxLen`.
    #[must_use]
    pub const fn group_concat_max_len(&self) -> u64 {
        self.group_concat_max_len
    }

    /// Go `SessionVars.PartitionPruneMode.Load()`.
    #[must_use]
    pub fn partition_prune_mode(&self) -> &str {
        &self.partition_prune_mode
    }

    /// Go `SessionVars.EnableINLJoinInnerMultiPattern`.
    #[must_use]
    pub const fn enable_inl_join_inner_multi_pattern(&self) -> bool {
        self.enable_inl_join_inner_multi_pattern
    }

    /// Go `SessionVars.TiFlashReplicaRead`.
    #[must_use]
    pub const fn tiflash_replica_read(&self) -> tidb_tiflash::ReplicaRead {
        self.tiflash_replica_read
    }

    /// Go `SessionVars.SessionAlias`.
    #[must_use]
    pub fn session_alias(&self) -> &str {
        &self.session_alias
    }

    /// Go `SessionVars.SlowLogRules`'s `RawRules`, empty when unset.
    #[must_use]
    pub fn slow_log_rules(&self) -> &str {
        &self.slow_log_rules
    }

    /// Go `SessionVars.GetMaxKeysRead`: `tidb_max_keys_read` limits index
    /// lookup work only inside a SELECT. DML and all non-SELECT statement
    /// contexts observe the zero (unlimited) sentinel even when the session
    /// has configured a positive value.
    #[must_use]
    pub const fn max_keys_read(&self, in_select_stmt: bool) -> u64 {
        if in_select_stmt {
            self.max_keys_read
        } else {
            0
        }
    }

    /// Go `SessionVars.MaxExecutionTime`, in milliseconds. A zero value
    /// preserves TiDB's unlimited-deadline sentinel.
    #[must_use]
    pub const fn max_execution_time(&self) -> u64 {
        self.max_execution_time
    }

    /// Go `SessionVars.DMLMaxExecutionTime`, in milliseconds; zero disables
    /// the transactional DML and COMMIT timeout.
    #[must_use]
    pub const fn dml_max_execution_time(&self) -> u64 {
        self.dml_max_execution_time
    }

    /// Go `SessionVars.ForeignKeyChecks`.
    #[must_use]
    pub const fn foreign_key_checks(&self) -> bool {
        self.foreign_key_checks
    }

    /// Go `SessionVars.EnableSharedLockUpgrade`: whether a statement's
    /// shared locks may be upgraded to exclusive ones (`newLockCtx`).
    #[must_use]
    pub const fn enable_shared_lock_upgrade(&self) -> bool {
        self.enable_shared_lock_upgrade
    }

    /// Go `SessionVars.RcWriteCheckTS`.
    #[must_use]
    pub const fn rc_write_check_ts(&self) -> bool {
        self.rc_write_check_ts
    }

    /// Go `SessionVars.GuaranteeLinearizability`.
    #[must_use]
    pub const fn guarantee_linearizability(&self) -> bool {
        self.guarantee_linearizability
    }

    /// Go `SessionVars.EnableReuseChunk`.
    #[must_use]
    pub const fn enable_reuse_chunk(&self) -> bool {
        self.enable_reuse_chunk
    }

    /// Go `SessionVars.EnableExternalTSRead`.
    #[must_use]
    pub const fn enable_external_ts_read(&self) -> bool {
        self.enable_external_ts_read
    }

    /// Go `SessionVars.StoreBatchSize`.
    #[must_use]
    pub const fn store_batch_size(&self) -> i64 {
        self.store_batch_size
    }

    /// Go `SessionVars.ConstraintCheckInPlacePessimistic`.
    #[must_use]
    pub const fn constraint_check_in_place_pessimistic(&self) -> bool {
        self.constraint_check_in_place_pessimistic
    }

    /// Go `SessionVars.TimeZone`, resolved from `SET time_zone` and retained
    /// until the next mutation or session-image reseed.
    #[must_use]
    pub fn session_time_zone(&self) -> tidb_datatype::SessionTimeZone {
        self.time_zone.clone()
    }

    /// Go `SessionVars.SelectLimit`, where `u64::MAX` means unlimited.
    #[must_use]
    pub const fn select_limit(&self) -> u64 {
        self.select_limit
    }

    /// Go `SessionVars.SelectivityFactor`, used by cardinality fallback
    /// estimation for predicates without statistics.
    #[must_use]
    pub const fn selectivity_factor(&self) -> f64 {
        self.selectivity_factor
    }

    /// Go `SessionVars.MultiStatementMode`: OFF=0 refuses a multi-statement
    /// COM_QUERY without the client capability, ON=1 admits it, and WARN=2
    /// admits it while deferring warning 8130 to the final statement.
    #[must_use]
    pub const fn multi_statement_mode(&self) -> u8 {
        self.multi_statement_mode
    }

    /// Go `SessionVars.EnablePreparedPlanCache`, updated when its normalized
    /// ON/OFF sysvar changes rather than looked up by each execution.
    #[must_use]
    pub const fn enable_prepared_plan_cache(&self) -> bool {
        self.enable_prepared_plan_cache
    }

    /// Go `SessionVars.SharedLockPromotion`, which makes `FOR SHARE` use the
    /// exclusive-lock path instead of the no-op shared-lock path.
    #[must_use]
    pub const fn shared_lock_promotion(&self) -> bool {
        self.shared_lock_promotion
    }

    /// Go `SessionVars.EnableWindowFunction`, updated by the normalized
    /// `tidb_enable_window_function` bool sysvar.
    #[must_use]
    pub const fn enable_window_function(&self) -> bool {
        self.enable_window_function
    }

    /// Go `SessionVars.EnableMView`, updated by the normalized
    /// `tidb_mview_enable` bool sysvar.
    #[must_use]
    pub const fn enable_mview(&self) -> bool {
        self.enable_mview
    }

    /// Go master `SessionVars.EnableFullOuterJoin`, updated by the normalized
    /// `tidb_enable_full_outer_join` bool sysvar.
    #[must_use]
    pub const fn enable_full_outer_join(&self) -> bool {
        self.enable_full_outer_join
    }

    /// Go `SessionVars.EnableRedactLog`.
    #[must_use]
    pub fn enable_redact_log(&self) -> &str {
        &self.enable_redact_log
    }

    /// Go `SessionVars.SlowTxnThreshold`, in milliseconds; 0 disables the
    /// slow transaction log.
    #[must_use]
    pub fn slow_txn_threshold(&self) -> u64 {
        self.slow_txn_threshold
    }

    /// Go `TiDBSlowTxnLogThreshold`'s `SetSession`:
    /// `s.SlowTxnThreshold = TidbOptUint64(val, logutil.DefaultSlowTxnThreshold)`.
    pub(crate) fn set_session_tidb_slow_txn_log_threshold(&mut self, value: &str) -> Result<(), VarError> {
        self.slow_txn_threshold =
            crate::varsutil::tidb_opt_uint64(value, tidb_logutil::DEFAULT_SLOW_TXN_THRESHOLD);
        Ok(())
    }

    /// Go `TiDBRedactLog`'s `SetGlobal` hook: the session that sets the
    /// GLOBAL value takes it as its own; Go master's refresh observers set it
    /// on their borrowed session (`setMVRefreshObserveRedaction`).
    pub fn set_enable_redact_log(&mut self, value: String) {
        self.enable_redact_log = value;
    }

    /// Go `SessionVars.BuildParserConfig`: the switches every statement this
    /// session parses runs under, plus the scanner encodings of
    /// `SessionVars.GetParseParams` (`CharsetConnection` from
    /// `character_set_connection`, `CharsetClient` from
    /// `character_set_client`, whose read error is Go's empty name).
    #[must_use]
    pub fn build_parser_config(&self) -> tidb_parser::ParserConfig {
        static CLIENT: crate::sysvar::StaticSysVarIndex =
            crate::sysvar::StaticSysVarIndex::new("character_set_client");
        static CONNECTION: crate::sysvar::StaticSysVarIndex =
            crate::sysvar::StaticSysVarIndex::new("character_set_connection");
        let charset_client = self.system_value_at(CLIENT.get()).unwrap_or_default();
        let charset_connection = self.system_value_at(CONNECTION.get()).unwrap_or_default();
        tidb_parser::ParserConfig {
            enable_window_function: self.enable_window_function,
            enable_strict_double_type_check: {
                static IDX: crate::sysvar::StaticSysVarIndex =
                    crate::sysvar::StaticSysVarIndex::new(tidb_vardef::tidb_vars::TIDB_ENABLE_STRICT_DOUBLE_TYPE_CHECK);
                self.system_value_at(IDX.get())
            }
                .map_or(
                    tidb_vardef::defaults::DEF_ENABLE_STRICT_DOUBLE_TYPE_CHECK,
                    |value| value.eq_ignore_ascii_case("ON") || value == "1",
                ),
            charset_client: tidb_charset::find_encoding(&charset_client),
            charset_connection: tidb_charset::find_encoding(&charset_connection),
        }
    }

    /// Go `SessionVars.BuildParserConfig()` alone: the session's parser
    /// switches over a fresh parser's default scanner encodings, which is
    /// what a parser the server makes for itself -- a stored view body's,
    /// `BuildDataSourceFromView` -- reads with.
    pub fn build_parser_switches(&self) -> tidb_parser::ParserConfig {
        static STRICT_DOUBLE: crate::sysvar::StaticSysVarIndex =
            crate::sysvar::StaticSysVarIndex::new(
                tidb_vardef::tidb_vars::TIDB_ENABLE_STRICT_DOUBLE_TYPE_CHECK,
            );
        let enable_strict_double_type_check = self
            .system_value_at(STRICT_DOUBLE.get())
            .map_or(
                tidb_vardef::defaults::DEF_ENABLE_STRICT_DOUBLE_TYPE_CHECK,
                |value| value.eq_ignore_ascii_case("ON") || value == "1",
            );
        tidb_parser::ParserConfig {
            enable_window_function: self.enable_window_function,
            enable_strict_double_type_check,
            ..tidb_parser::ParserConfig::default()
        }
    }

    /// Go `SessionVars.TiFlashMaxBytesBeforeExternalJoin`.
    #[must_use]
    pub const fn tiflash_max_bytes_before_external_join(&self) -> i64 {
        self.ti_flash_max_bytes_before_ext_join
    }

    /// Go `SessionVars.TiFlashMaxBytesBeforeExternalGroupBy`.
    #[must_use]
    pub const fn tiflash_max_bytes_before_external_group_by(&self) -> i64 {
        self.ti_flash_max_bytes_before_ext_agg
    }

    /// Go `SessionVars.TiFlashMaxBytesBeforeExternalSort`.
    #[must_use]
    pub const fn tiflash_max_bytes_before_external_sort(&self) -> i64 {
        self.ti_flash_max_bytes_before_ext_sort
    }

    /// Go `SessionVars.TiFlashMemQuotaQueryPerNode`.
    #[must_use]
    pub const fn tiflash_mem_quota_query_per_node(&self) -> i64 {
        self.ti_flash_mem_quota_query_per_node
    }

    /// Go `SessionVars.TiFlashQuerySpillRatio`.
    #[must_use]
    pub const fn tiflash_query_spill_ratio(&self) -> f64 {
        self.ti_flash_query_spill_ratio
    }

    /// Go `SessionVars.BulkDMLEnabled`, set by `tidb_dml_type`.
    /// Go `SessionVars.UseLowResolutionTSO`: a user connection's
    /// `tidb_low_resolution_tso`.
    #[must_use]
    pub fn use_low_resolution_tso(&self) -> bool {
        !self.restricted_sql && self.low_resolution_tso && self.connection_id.is_some_and(|id| id > 0)
    }

    #[must_use]
    pub const fn bulk_dml_enabled(&self) -> bool {
        self.bulk_dml_enabled
    }

    /// Go `SessionVars.BatchInsert`, set by `tidb_batch_insert`.
    #[must_use]
    pub const fn batch_insert(&self) -> bool {
        self.batch_insert
    }

    /// Go `SessionVars.CDCWriteSource`, set by `tidb_cdc_write_source`:
    /// the TiCDC instance this session writes for, 0 for none.
    #[must_use]
    pub const fn cdc_write_source(&self) -> u64 {
        self.cdc_write_source
    }

    /// Go `SessionVars.EnableLazyCursorFetch`, set by
    /// `tidb_enable_lazy_cursor_fetch` (`TiDBOptOn`). Read from the table
    /// rather than cached: only a cursor-mode `COM_STMT_EXECUTE` asks.
    #[must_use]
    pub fn enable_lazy_cursor_fetch(&self) -> bool {
        static IDX: crate::sysvar::StaticSysVarIndex =
            crate::sysvar::StaticSysVarIndex::new(tidb_vardef::tidb_vars::TIDB_ENABLE_LAZY_CURSOR_FETCH);
        self.system_value_at(IDX.get())
            .map(|value| value.eq_ignore_ascii_case("ON") || value == "1")
            .unwrap_or(tidb_vardef::defaults::DEF_TIDB_ENABLE_LAZY_CURSOR_FETCH)
    }

    /// Go `SessionVars.PessimisticTransactionFairLocking`, set by
    /// `tidb_pessimistic_txn_fair_locking`.
    #[must_use]
    pub const fn pessimistic_transaction_fair_locking(&self) -> bool {
        self.pessimistic_transaction_fair_locking
    }

    /// Go `SessionVars.GetReplicaRead`, the typed KV replica-read mode.
    #[must_use]
    pub const fn replica_read(&self) -> tidb_kv::ReplicaReadType {
        self.replica_read
    }

    /// Go `SessionVars.AnalyzeStoreBatchSize`, where zero disables Analyze
    /// store batching.
    #[must_use]
    pub const fn analyze_store_batch_size(&self) -> i64 {
        self.analyze_store_batch_size
    }

    /// Go `SessionVars.QueryCopStoreLimit`, where zero disables query-level
    /// per-store coprocessor request limiting.
    #[must_use]
    pub const fn query_cop_store_limit(&self) -> i64 {
        self.query_cop_store_limit
    }

    /// Updates ONE registry-indexed slot of the session image after the
    /// authoritative map changed. Statement-scoped save/restore pairs call
    /// this a handful of times each, so a whole-image rebuild here would run
    /// per statement -- the exact cost the image exists to avoid.
    ///
    /// `None` restores the registry default (the map no longer holds `name`).
    fn note_system_change(&mut self, name: &str) {
        let resolved = match self.systems.get(name) {
            Some(value) => Some(Arc::from(value.as_str())),
            None => None,
        };
        if let Some(index) = crate::sysvar::sys_var_index_lookup(name) {
            if let Some(slot) = self.session_resolved.values.get_mut(index) {
                *slot = resolved;
            }
        }
    }

    /// The session-tier twin of [`GlobalSysvars::refresh_resolved`]: one flat
    /// registry-indexed table of the current `systems` overrides.
    #[inline(never)] // seldom run: kept out of its hot caller
    fn build_session_image(systems: &HashMap<String, String>) -> ResolvedGlobals {
        let mut slots: Vec<Option<Arc<str>>> =
            std::vec::Vec::with_capacity(crate::sysvar::sys_var_count());
        slots.resize_with(crate::sysvar::sys_var_count(), || None);
        for (name, value) in systems {
            if let Some(index) = crate::sysvar::sys_var_index_lookup(name) {
                slots[index] = Some(Arc::from(value.as_str()));
            }
        }
        ResolvedGlobals {
            values: slots.into(),
            ..ResolvedGlobals::default()
        }
    }

    /// Reads a system variable the way `SELECT @@name` does.
    ///
    /// A variable with SESSION scope answers from this session's own copy, and
    /// one with GLOBAL scope only answers from the shared table -- Go's
    /// `GetSessionOrGlobalSystemVar` falls through to `GetGlobalSystemVar`
    /// exactly when `sv.HasSessionScope()` is false. Without that fall-through
    /// a global-only variable would report the registry default forever, no
    /// matter what `SET GLOBAL` wrote (captured: after
    /// `set @@global.tidb_mem_oom_action='LOG'`, `select @@tidb_mem_oom_action`
    /// reports `LOG`).
    /// The mutation stamp for [`SessionVars`]-derived caches; see the field.
    #[must_use]
    pub fn generation(&self) -> u64 {
        self.generation
    }

    /// Reads a system variable without cloning its bytes when the session owns
    /// the value or the registry supplies a static default. This is Rust's
    /// equivalent of Go copying a string header out of `SessionVars.systems`.
    pub fn system_value(&self, name: &str) -> Result<Cow<'_, str>, VarError> {
        let Some(index) = crate::sysvar::sys_var_index_lookup(name) else {
            return Err(tidb_terror::MysqlError::from_terror(
                &crate::variable_errors::ERR_UNKNOWN_SYSTEM_VAR
                    .gen_with_stack_by_args(&[(name.to_ascii_lowercase()).into()]),
            ));
        };
        self.system_value_at(index)
    }

    /// A boolean variable's session value (`ON`, `1`, `TRUE`, `YES`), or
    /// `default` for a name the registry does not know.
    pub fn system_bool(&self, name: &str, default: bool) -> bool {
        match self.system_value(name) {
            Ok(value) => ["ON", "1", "TRUE", "YES"]
                .iter()
                .any(|on| value.eq_ignore_ascii_case(on)),
            Err(_) => default,
        }
    }

    /// [`Self::system_value`] for a caller that already holds the variable's
    /// registry index (see [`crate::sysvar::StaticSysVarIndex`]), which skips
    /// only the name-to-index hash probe. Every other step, and the error a
    /// node-tier read can raise, is what [`Self::system_value`] does.
    pub fn system_value_at(&self, index: usize) -> Result<Cow<'_, str>, VarError> {
        let def = crate::sysvar::sys_var_at(index);
        // An INSTANCE-scoped variable has no session copy either, and its
        // node-wide value is the only one there is: without this arm a
        // `SET GLOBAL tidb_general_log = 1` would store a value that
        // `SELECT @@tidb_general_log` never consults. A NONE-scope variable
        // (`port`, `socket`) reads the same node tier, which is where the
        // startup `set_global_vars` push (Go `variable.SetSysVar`) lives.
        if !def.has_session_scope() {
            return self
                .globals()
                .get_by_registry_index(index)
                .and_then(|value| global_get_hook(def, &self.vardef(), value).map(Cow::Owned));
        }
        // Go `GetSessionOrGlobalSystemVar`: a variable with a `GetSession`
        // hook answers from it ("shortcut to the getter").
        if let Some(get_session) = def.get_session {
            return get_session(self).map(Cow::Owned);
        }
        self.stored_system_value_at(index)
    }

    /// The value the session's variable table holds for a session-scoped
    /// variable (its own copy, else the global or default it reads), without
    /// a `GetSession` hook's answer: what Go's `s.systems` / global tier give.
    fn stored_system_value_at(&self, index: usize) -> Result<Cow<'_, str>, VarError> {
        let def = crate::sysvar::sys_var_at(index);
        if let Some(value) = self.session_resolved.values.get(index) {
            if let Some(value) = value.as_ref() {
                return Ok(Cow::Borrowed(value.as_ref()));
            }
            if self.session_resolved.values.len() == crate::sysvar::sys_var_count() {
                // A full-length image is current by construction -- every
                // `systems` mutation republishes it before returning.
                return self
                    .unseeded_global_value(index)
                    .unwrap_or_else(|| Ok(crate::sysvar::effective_default_value(def)));
            }
        }
        // The registry name is the lowercase key `systems` is written under,
        // so the caller's spelling needs no second lowercasing here.
        if let Some(value) = self.systems.get(def.name) {
            return Ok(Cow::Borrowed(value.as_str()));
        }
        self.unseeded_global_value(index)
            .unwrap_or_else(|| Ok(crate::sysvar::effective_default_value(def)))
    }

    /// Go `GetSessionOrGlobalSystemVar` for a variable `SkipInit` left out of
    /// the session: its first session read takes the GLOBAL value and keeps
    /// it (Go stores it into `s.systems`), so a later `SET GLOBAL` does not
    /// change what this session reads.
    fn unseeded_global_value(&self, index: usize) -> Option<Result<Cow<'_, str>, VarError>> {
        let def = crate::sysvar::sys_var_at(index);
        if !(def.skip_init() && def.has_global_scope()) {
            return None;
        }
        let mut first_reads = self
            .first_read_globals
            .0
            .lock()
            .expect("first-read globals lock poisoned");
        if let Some(value) = first_reads.get(&index) {
            return Some(Ok(Cow::Owned(value.clone())));
        }
        Some(self.globals().get_by_registry_index(index).and_then(|value| {
            let value = global_get_hook(def, &self.vardef(), value)?;
            first_reads.insert(index, value.clone());
            Ok(Cow::Owned(value))
        }))
    }

    /// Go `vardef.EnableNoopVariables`: the GLOBAL
    /// `tidb_enable_noop_variables` switch.
    #[must_use]
    pub fn enable_noop_variables(&self) -> bool {
        self.globals().enable_noop_variables()
    }

    /// Go `vardef.RestrictedReadOnly` (`tidb_restricted_read_only`).
    #[must_use]
    pub fn restricted_read_only(&self) -> bool {
        self.globals().restricted_read_only()
    }

    /// Go `vardef.VarTiDBSuperReadOnly` (`tidb_super_read_only`).
    #[must_use]
    pub fn super_read_only(&self) -> bool {
        self.globals().super_read_only()
    }

    /// Go's typed `tidb_enable_instance_plan_cache` global switch.
    #[must_use]
    pub fn enable_instance_plan_cache(&self) -> bool {
        self.globals().enable_instance_plan_cache()
    }

    /// Go's typed `tidb_enable_prepared_plan_cache_memory_monitor` global.
    #[must_use]
    pub fn prepared_plan_cache_memory_monitor(&self) -> bool {
        self.globals().prepared_plan_cache_memory_monitor()
    }

    /// Go's `vardef.PreparedPlanCacheMemoryGuardRatio`.
    #[must_use]
    pub fn prepared_plan_cache_memory_guard_ratio(&self) -> f64 {
        self.globals().prepared_plan_cache_memory_guard_ratio()
    }

    /// Go's typed `tidb_enable_slow_log` instance switch.
    #[must_use]
    pub fn enable_slow_log(&self) -> bool {
        self.globals().enable_slow_log()
    }

    /// Go's typed `tidb_slow_log_threshold` instance setting (milliseconds).
    #[must_use]
    pub fn slow_log_threshold(&self) -> i64 {
        self.globals().slow_log_threshold()
    }

    /// Go's typed `vardef.QueryLogMaxLen` (`tidb_query_log_max_len`).
    #[must_use]
    pub fn query_log_max_len(&self) -> i32 {
        self.globals().query_log_max_len()
    }

    pub fn get_system(&self, name: &str) -> Result<String, VarError> {
        self.system_value(name).map(Cow::into_owned)
    }

    /// An explicit `SET timestamp = x` override, which pins every statement's
    /// clock. Reading `@@timestamp` itself (Go's `GetSession` hook) answers
    /// the CURRENT statement's time when no override is set, so a value read
    /// through [`Self::get_system`] must never be kept past one statement.
    pub fn timestamp_override(&self) -> Option<f64> {
        self.systems
            .get("timestamp")
            .filter(|value| !value.is_empty() && value.as_str() != "0")
            .and_then(|value| crate::varsutil::parse_float(value).ok())
    }

    /// Go `GetSessionStatesSystemVar`: the value a session-state migration
    /// encodes for `name`, and whether to encode it -- the variable's
    /// `GetStateValue` if it has one, else its `GetSession`, else only the
    /// session's cached value (no global or default fallback, so an
    /// untouched variable is omitted and the destination keeps its own).
    pub fn get_session_states_system_var(&self, name: &str) -> Result<(String, bool), VarError> {
        let Some(index) = crate::sysvar::sys_var_index_lookup(name) else {
            return Err(tidb_terror::MysqlError::from_terror(
                &crate::variable_errors::ERR_UNKNOWN_SYSTEM_VAR
                    .gen_with_stack_by_args(&[(name.to_ascii_lowercase()).into()]),
            ));
        };
        let definition = crate::sysvar::sys_var_at(index);
        // Call GetStateValue first if it exists. Otherwise, call GetSession.
        if let Some(get_state_value) = definition.get_state_value {
            return get_state_value(self);
        }
        if let Some(get_session) = definition.get_session {
            return get_session(self).map(|value| (value, true));
        }
        // Only get the cached value. No need to check the global or default value.
        let key = crate::sysvar::lowered_if_needed(name);
        let first_read = self
            .first_read_globals
            .0
            .lock()
            .expect("first-read globals lock poisoned")
            .get(&index)
            .cloned();
        Ok(match self.systems.get(key.as_ref()).or(first_read.as_ref()) {
            Some(value) => (value.clone(), true),
            None => (String::new(), false),
        })
    }

    /// Go `timestamp`'s `GetStateValue`: an explicit override that is not
    /// the default.
    pub(crate) fn get_state_timestamp(&self) -> Result<(String, bool), VarError> {
        Ok(match self.systems.get("timestamp") {
            Some(timestamp) => (timestamp.clone(), timestamp != tidb_vardef::defaults::DEF_TIMESTAMP),
            None => (String::new(), false),
        })
    }

    /// Go `getSnapshotTSState` (f137844d4ff): the effective snapshot, which
    /// can differ from the cached string after a `time_zone` change or a
    /// `tx_read_ts`; the client's spelling is kept while it still denotes it.
    pub(crate) fn get_snapshot_ts_state(&self) -> Result<(String, bool), VarError> {
        if self.snapshot_ts == 0 {
            return Ok((String::new(), false));
        }
        if let Some(value) = self.systems.get("tidb_snapshot") {
            if parse_read_timestamp(value, &self.time_zone, true).is_ok_and(|ts| ts == self.snapshot_ts) {
                return Ok((value.clone(), true));
            }
        }
        Ok((self.snapshot_ts.to_string(), true))
    }

    /// Go `getTxnReadTSState`: a pending read timestamp as a datetime in the
    /// session zone (a consumed or snapshot-cleared one is not replayed); one
    /// the zone cannot represent exactly (a DST rollback) refuses migration.
    pub(crate) fn get_txn_read_ts_state(&self) -> Result<(String, bool), VarError> {
        let ts = self.txn_read_ts;
        if ts == 0 {
            return Ok((String::new(), false));
        }
        let physical_ms = tikv_client::oracle::extract_physical(ts);
        let utc = chrono::DateTime::<chrono::Utc>::from_timestamp_millis(physical_ms).unwrap_or_default();
        let local = match &self.time_zone {
            tidb_datatype::SessionTimeZone::Local => utc.with_timezone(&chrono::Local).naive_local(),
            tidb_datatype::SessionTimeZone::Fixed { offset_secs, .. } => {
                (utc + chrono::Duration::seconds(i64::from(*offset_secs))).naive_utc()
            }
            tidb_datatype::SessionTimeZone::Named(zone) => utc.with_timezone(zone).naive_local(),
        };
        let value = local.format("%Y-%m-%d %H:%M:%S%.3f").to_string();
        let restored = parse_read_timestamp(&value, &self.time_zone, true)?;
        if restored != ts {
            return Err(tidb_terror::MysqlError::from_terror(
                &tidb_sessionstates::sessionstates_errors::ERR_CANNOT_MIGRATE_SESSION
                    .gen_with_stack_by_args(&["tx_read_ts cannot be represented in the session time zone".into()]),
            ));
        }
        Ok((value, true))
    }

    /// Go `last_insert_id` / `identity`'s `GetStateValue`: never migrated.
    pub(crate) fn get_state_never(&self) -> Result<(String, bool), VarError> {
        Ok((String::new(), false))
    }

    /// Go `tx_isolation_one_shot`'s `GetStateValue`.
    pub(crate) fn get_state_tx_isolation_one_shot(&self) -> Result<(String, bool), VarError> {
        let (state, value) = &self.txn_isolation_level_one_shot;
        Ok(if *state == TxnIsolationLevelOneShotState::Def {
            (String::new(), false)
        } else {
            (value.clone(), true)
        })
    }

    /// Go `rand_seed1`'s `GetStateValue`.
    pub(crate) fn get_state_rand_seed1(&self) -> Result<(String, bool), VarError> {
        Ok((self.rng.get_seed1().to_string(), true))
    }

    /// Go `rand_seed2`'s `GetStateValue`.
    pub(crate) fn get_state_rand_seed2(&self) -> Result<(String, bool), VarError> {
        Ok((self.rng.get_seed2().to_string(), true))
    }

    /// A snapshot of the session overrides `name` (and its alias) currently
    /// hold, for a statement-scoped write to put back afterwards.
    ///
    /// `None` for a name with no override records the ABSENCE, so restoring it
    /// leaves the variable tracking the registry default rather than pinning
    /// it to the default's text.
    #[must_use]
    pub fn snapshot_system(&self, name: &str) -> Vec<(String, Option<String>)> {
        let key = name.to_ascii_lowercase();
        let mut keys = vec![key.clone()];
        if let Some(other) = alias_of(&key) {
            keys.push(other.to_owned());
        }
        keys.into_iter()
            .map(|key| {
                let previous = self.systems.get(&key).cloned();
                (key, previous)
            })
            .collect()
    }

    /// Go `SessionVars.GetCharsetInfo`.
    #[must_use]
    pub fn charset_info(&self) -> CharsetInfo {
        let value = |name, default: &str| self.get_system(name).unwrap_or_else(|_| default.to_owned());
        std::sync::Arc::new((
            value("character_set_connection", "utf8mb4"),
            value("collation_connection", "utf8mb4_bin"),
        ))
    }

    /// The charset the statement an EXECUTE runs was parsed with, at PREPARE;
    /// `None` when the running statement is no prepared one.
    pub fn set_prepared_charset_info(&mut self, info: Option<CharsetInfo>) {
        self.prepared_charset_info = info;
    }

    /// The charset the running statement was parsed with (Go
    /// `SessionVars.GetParseParams`), which its literals keep, where it may
    /// differ from [`Self::charset_info`].
    #[must_use]
    pub fn parser_charset_info(&self) -> Option<&CharsetInfo> {
        self.prepared_charset_info
            .as_ref()
            .or_else(|| self.before_set_var_hint.as_ref().map(|before| &before.charset_info))
    }

    /// What the statement took before its `SET_VAR` hints, once one of them
    /// replaced a variable that matters to it.
    #[must_use]
    pub const fn before_set_var_hint(&self) -> Option<&BeforeSetVarHint> {
        self.before_set_var_hint.as_ref()
    }

    /// A `SET_VAR` hint is about to set `name`.
    pub fn note_set_var_hint(&mut self, name: &str) {
        if self.before_set_var_hint.is_none()
            && matches!(name, "sql_mode" | "time_zone" | "character_set_connection" | "collation_connection")
        {
            self.before_set_var_hint = Some(BeforeSetVarHint {
                sql_mode: self.sql_mode(),
                time_zone: self.session_time_zone(),
                charset_info: self.charset_info(),
            });
        }
    }

    /// Ends the statement's `SET_VAR` hints: puts back what they replaced.
    pub fn restore_set_var_hints(&mut self, replaced: Vec<(String, Option<String>)>) {
        self.restore_system(replaced);
        self.before_set_var_hint = None;
    }

    /// Puts back what [`Self::snapshot_system`] recorded: Go's
    /// `SetSystemVar(name, old)` of a statement-scoped write, whose
    /// `SetSession` brings the typed session state back with the value. An
    /// absent override is removed again, and the hook sees the value the
    /// variable then reads.
    pub fn restore_system(&mut self, snapshot: Vec<(String, Option<String>)>) {
        if snapshot.is_empty() {
            return;
        }
        for (key, previous) in snapshot {
            match previous {
                Some(value) => {
                    self.session_resolved.note(key.as_str(), Some(value.as_str()));
                    self.systems.insert(key.clone(), value);
                }
                None => {
                    self.session_resolved.note(key.as_str(), None);
                    self.systems.remove(&key);
                }
            }
            if let Some(hook) = get_sys_var(&key).and_then(|def| def.set_session) {
                // The stored value, not a `GetSession` hook's answer: that
                // hook reads the typed field the overlay set, so it would
                // hand the overlay back (Go `SetSystemVar(name, old)`
                // restores the value read before the overlay).
                let index = crate::sysvar::sys_var_index_lookup(&key)
                    .expect("a snapshot names a registered variable");
                let value = self
                    .stored_system_value_at(index)
                    .expect("a snapshot names a session variable")
                    .into_owned();
                hook(self, &value).expect("a restored value was validated before it was stored");
            }
        }
        self.generation += 1;
    }

    /// Reads `@@global.name`: always the shared table's live value, never
    /// this session's own copy. Go's `ErrIncorrectGlobalLocalVar` (1238) when
    /// the variable has no GLOBAL scope at all to read.
    pub fn get_global(&self, name: &str) -> Result<String, VarError> {
        self.globals().get_for_global_scope(name)
    }

    /// The session's keyspace runtime's values of the vardef global statics
    /// (Go reads `vardef.X` process atomics): the process statics unless the
    /// keyspace owns its values (multi-keyspace design §6.3).
    pub fn vardef(&self) -> Arc<tidb_vardef::VardefSnapshot> {
        self.vardef.clone().unwrap_or_else(tidb_vardef::snapshot::process)
    }

    /// Makes the session read and write `vardef` (a keyspace runtime's
    /// `SetGlobal` hooks run over a session that carries it).
    pub fn set_vardef(&mut self, vardef: Arc<tidb_vardef::VardefSnapshot>) {
        self.vardef = Some(vardef);
    }

    /// Go `SessionVars.GlobalVarsAccessor`, which the session installs when
    /// it is created; reading the GLOBAL tier before then is Go's nil
    /// dereference.
    fn globals(&self) -> &dyn crate::GlobalVarAccessor {
        self.globals
            .as_deref()
            .expect("SessionVars.GlobalVarsAccessor is installed by the session")
    }

    /// Shares the currently selected global accessor, not its values. Account
    /// writes may temporarily swap this owner for a scratch validation table.
    /// The address of the installed GLOBAL-variable accessor, 0 when none is.
    #[must_use]
    pub fn global_sysvars_identity(&self) -> usize {
        self.globals.as_ref().map_or(0, |globals| Arc::as_ptr(globals) as *const () as usize)
    }

    pub fn global_sysvars(&self) -> Arc<dyn crate::GlobalVarAccessor> {
        Arc::clone(
            self.globals
                .as_ref()
                .expect("SessionVars.GlobalVarsAccessor is installed by the session"),
        )
    }

    pub fn global_sysvar_accessor(&self) -> Arc<dyn crate::GlobalSysvarAccessor> {
        self.global_sysvars()
    }

    /// Reads Go's two process-wide typed statement-memory settings without
    /// converting their GLOBAL sysvar text on every statement.
    pub fn statement_memory_policy(&self) -> (tidb_vardef::OomAction, bool) {
        self.globals().statement_memory_policy()
    }

    /// Go's process-wide `vardef.CheckMb4ValueInUTF8` switch, typed once per
    /// GLOBAL publication.
    pub fn check_mb4_value_in_utf8(&self) -> bool {
        self.globals().check_mb4_value_in_utf8()
    }

    /// Go `tidb_enable_collect_execution_info` instance switch.
    #[must_use]
    pub fn enable_collect_execution_info(&self) -> bool {
        tidb_config::config_tree::config::with_global_config(|cfg| {
            cfg.instance.enable_collect_execution_info.load()
        })
    }

    /// Go's process-wide `vardef.EnableCheckConstraint` switch, typed once per
    /// GLOBAL publication.
    pub fn enable_check_constraint(&self) -> bool {
        self.globals().enable_check_constraint()
    }

    /// Go's process-wide resource-control enable switch, published by the
    /// GLOBAL sysvar hook and consumed by statement hint admission.
    pub fn resource_control_enabled(&self) -> bool {
        self.globals().resource_control_enabled()
    }

    /// Go's process-wide resource-control strict-mode switch.
    pub fn resource_control_strict_mode(&self) -> bool {
        self.globals().resource_control_strict_mode()
    }

    /// Sets a session system variable, validating the value as Go's
    /// `ValidateFromType` does: the stored value is the normalized one, and
    /// an out-of-range value is clamped exactly as Go clamps it.
    ///
    /// A read-only variable is Go's `ErrIncorrectGlobalLocalVar`. A
    /// GLOBAL-only variable is Go's `ErrGlobalVariable` (1229): `SET
    /// SESSION`/plain `SET` cannot touch it, only `SET GLOBAL` can.
    ///
    /// The warnings of the check are dropped here; [`Self::set_system_var`]
    /// is the form that reports them to the statement.
    pub fn set_system(&mut self, name: &str, value: String) -> Result<(), VarError> {
        let def = get_sys_var(name).ok_or_else(|| {
            tidb_terror::MysqlError::from_terror(
                &crate::variable_errors::ERR_UNKNOWN_SYSTEM_VAR
                    .gen_with_stack_by_args(&[(name.to_ascii_lowercase()).into()]),
            )
        })?;
        if def.is_read_only() {
            return Err(tidb_terror::MysqlError::from_terror(
                &crate::variable_errors::ERR_INCORRECT_SCOPE.gen_with_stack_by_args(&[
                    (name.to_ascii_lowercase()).into(),
                    "read only".into(),
                ]),
            ));
        }
        // Go's `InternalSessionVariable` marker hides this name from explicit
        // `SET SESSION` while retaining its unqualified/internal read path.
        // Keep the SQL setter from bypassing that visibility rule.
        if def.is_internal_session_variable() {
            return Err(tidb_terror::MysqlError::from_terror(
                &crate::variable_errors::ERR_UNKNOWN_SYSTEM_VAR
                    .gen_with_stack_by_args(&[(name.to_ascii_lowercase()).into()]),
            ));
        }
        if !def.has_session_scope() {
            return Err(tidb_terror::MysqlError::from_terror(
                &crate::variable_errors::ERR_GLOBAL_VARIABLE
                    .gen_with_stack_by_args(&[(name.to_ascii_lowercase()).into()]),
            ));
        }
        // Go validates siblings through typed SessionVars fields. The textual
        // snapshot value can differ after SetExecutor rolls back a failed SET.
        let lookup = |sibling: &str| {
            if sibling.eq_ignore_ascii_case("tidb_snapshot") {
                Some(self.snapshot_ts.to_string())
            } else {
                self.get_system(sibling).ok()
            }
        };
        let validated = def
            .validate_in_scope_with_lookup(&value, SCOPE_SESSION, Some(&lookup))
            .map_err(|error| validation_var_error(name, &value, error))?;
        let key = name.to_ascii_lowercase();
        self.set_session_from_hook(key, validated)
    }

    /// Go `SessionVars.SetSystemVarWithoutValidation`: stores `value` for a
    /// registered session variable through its session hook only. No
    /// `Validation` closure, scope check or read-only check runs, so a
    /// caller that already holds a canonical value (Go `session.SetCollation`
    /// seeding the handshake collation) writes it exactly as Go does.
    pub fn set_system_var_without_validation(
        &mut self,
        name: &str,
        value: String,
    ) -> Result<(), VarError> {
        if get_sys_var(name).is_none() {
            return Err(tidb_terror::MysqlError::from_terror(
                &crate::variable_errors::ERR_UNKNOWN_SYSTEM_VAR
                    .gen_with_stack_by_args(&[(name.to_ascii_lowercase()).into()]),
            ));
        }
        self.set_session_from_hook(name.to_ascii_lowercase(), value)
    }

    /// Go `SysVar.SetSessionFromHook`: the variable's `SetSession` hook, the
    /// stored value, and the same value for its alias. Shared by the
    /// validating [`Self::set_system`] and
    /// [`Self::set_system_var_without_validation`], so both writers keep the
    /// typed fields and derived variables in lockstep.
    fn set_session_from_hook(&mut self, key: String, value: String) -> Result<(), VarError> {
        // Go `SetSessionFromHook`: the variable's `SetSession` first (a
        // refusal stores nothing), then the value under its name and alias.
        if let Some(hook) = get_sys_var(&key).and_then(|def| def.set_session) {
            hook(self, &value)?;
        }
        // Go `SetSessionFromHook`: the alias takes the SAME stored value, with
        // its own validation skipped -- `tx_isolation` and
        // `transaction_isolation` are one value under two spellings.
        if let Some(other) = alias_of(&key) {
            self.systems.insert(other.to_owned(), value.clone());
        }
        self.systems.insert(key.clone(), value.clone());
        self.note_system_change(&key);
        if let Some(other) = alias_of(&key) {
            self.note_system_change(other);
        }
        self.generation += 1;
        Ok(())
    }

    /// `SET GLOBAL name = value`: writes only the shared table, never this
    /// session's own `@@name`. Go's `ErrLocalVariable` (1228) when the
    /// variable is SESSION-only, so there is no global copy to set.
    pub fn set_global(&mut self, name: &str, value: String) -> Result<(), VarError> {
        self.globals()
            .set_with_time_zone(name, value, &self.time_zone)
    }

    /// `SET INSTANCE name = value`: writes the node-local tier, never this
    /// session's own copy (an instance-scoped variable has none).
    pub fn set_instance(&mut self, name: &str, value: String) -> Result<(), VarError> {
        self.globals().set_instance(name, value)
    }

    /// Points this session at a different shared GLOBAL table for one
    /// statement, answering the one it was using -- the GLOBAL-tier twin
    /// of [`crate::privilege::PrivilegeRegistry`]'s `swap_privileges`. A
    /// convergence node validates one `SET GLOBAL` against a scratch table
    /// read from the cluster before persisting it, and must be able to put
    /// the live table back unconditionally if the statement fails.
    pub fn swap_globals(
        &mut self,
        globals: Option<Arc<dyn crate::GlobalVarAccessor>>,
    ) -> Option<Arc<dyn crate::GlobalVarAccessor>> {
        std::mem::replace(&mut self.globals, globals)
    }

    /// `SET INSTANCE name = DEFAULT`.
    pub fn reset_instance(&mut self, name: &str) -> Result<(), VarError> {
        self.globals().reset_instance(name)
    }

    /// Go's `SET x = DEFAULT`.
    ///
    /// DEFAULT is not "forget the override". Go `SetExecutor.getVarValue`
    /// RESOLVES it to a string --
    /// `variable.GlobalSystemVariableInitialValue(sysVar.Name, sysVar.Value)`
    /// -- and then writes that string through the ordinary session-set path.
    /// The difference is the whole point of that call: four variables ship a
    /// registry value that a real install never runs with
    /// (`tidb_row_format_version` is `1` in the struct and `2` everywhere
    /// else), so clearing the override answers a value no TiDB reports.
    /// Captured on a v8.5.6 playground: `SET tidb_row_format_version =
    /// DEFAULT; SELECT @@tidb_row_format_version` reads `2` on a Go node.
    /// Go `GetGlobalSysVar` as a SESSION `SET x = DEFAULT` reads it: the
    /// stored GLOBAL value, or -- when nothing was ever stored -- the value
    /// bootstrap writes into `mysql.global_variables`
    /// (`globalSystemVariableInitialValue`). A variable without a global scope
    /// answers its compiled default.
    pub fn global_value_for_session_default(&self, name: &str) -> Result<String, VarError> {
        let def = get_sys_var(name).ok_or_else(|| {
            tidb_terror::MysqlError::from_terror(
                &crate::variable_errors::ERR_UNKNOWN_SYSTEM_VAR
                    .gen_with_stack_by_args(&[(name.to_ascii_lowercase()).into()]),
            )
        })?;
        let default = crate::sysvar::effective_default(def);
        if !def.has_global_scope() {
            return Ok(default);
        }
        if let Some(value) = def.get_global_from_hook(&self.vardef()) {
            return value;
        }
        if let Some(stored) = self.globals().overrides().get(def.name) {
            return Ok(stored.clone());
        }
        Ok(global_system_variable_initial_value(def))
    }

    /// Go `SetExecutor.setCharset` (`pkg/executor/set.go`): `SET NAMES`
    /// when `is_set_names`, otherwise `SET CHARACTER SET`. `DEFAULT` arrives
    /// as Go's `mysql.DefaultCharset` with no collation.
    ///
    /// Without a collation, `utf8mb4` takes the session's
    /// `default_collation_for_utf8mb4` and any other charset its default
    /// collation. A named collation resolves through Go's
    /// `collate.GetCollationByName` (unknown, or unsupported by the new
    /// collation framework, is 1273) and must belong to `charset` (1253).
    /// `SET NAMES` then writes the three `SetNamesVariables` and
    /// `collation_connection`; `SET CHARACTER SET` writes the client and
    /// results charsets and takes the connection pair from the GLOBAL
    /// database charset and collation.
    pub fn set_charset(
        &mut self,
        charset: &str,
        collation: Option<&str>,
        is_set_names: bool,
    ) -> Result<(), VarError> {
        // Go's parser validates the charset name (`charset.GetCharsetInfo`)
        // and answers 1115 `Unknown character set: '...'`; this parser
        // defers that check here, which is what makes `SET NAMES anyword` a
        // runtime error.
        let Ok(charset_info) = tidb_charset::get_charset_info(charset) else {
            return Err(tidb_terror::MysqlError::from_sql_error(
                tidb_mysql::errors::SqlError::new(
                    tidb_mysql::errors::errcode::ErrUnknownCharacterSet,
                    &[tidb_mysql::errors::FormatArg::from(charset)],
                ),
            ));
        };
        let collation = match collation {
            None if charset == "utf8mb4" => self.get_system("default_collation_for_utf8mb4")?,
            None => charset_info.default_collation,
            Some(name) => {
                let collation = crate::sysvar::supported_collation(name, name)
                    .map_err(VarError::from_sql_error)?;
                if collation.charset_name != charset {
                    return Err(tidb_terror::MysqlError::from_sql_error(
                        tidb_mysql::errors::SqlError::new(
                            tidb_mysql::errors::errcode::ErrCollationCharsetMismatch,
                            &[
                                tidb_mysql::errors::FormatArg::from(collation.name.as_str()),
                                tidb_mysql::errors::FormatArg::from(charset),
                            ],
                        ),
                    ));
                }
                name.to_owned()
            }
        };
        if is_set_names {
            for name in [
                "character_set_client",
                "character_set_connection",
                "character_set_results",
            ] {
                self.set_system(name, charset.to_owned())?;
            }
            self.set_system("collation_connection", collation)?;
            return Ok(());
        }
        // Set charset statement, see also
        // https://dev.mysql.com/doc/refman/8.0/en/set-character-set.html.
        for name in ["character_set_client", "character_set_results"] {
            self.set_system(name, charset.to_owned())?;
        }
        let charset_database = self.get_global("character_set_database")?;
        let collation_database = self.get_global("collation_database")?;
        self.set_system("character_set_connection", charset_database)?;
        self.set_system("collation_connection", collation_database)?;
        Ok(())
    }

    /// The parsed `tidb_opt_fix_control` map used by planner consumers.
    #[must_use]
    pub fn optimizer_fix_control(&self) -> &OptimizerFixControl {
        &self.optimizer_fix_control
    }
}

/// Go `strconv.FormatFloat(value, 'f', -1, 64)`.
fn format_double(value: f64) -> String {
    tidb_go_strconv::format_float(value, b'f', -1, 64)
}


/// Go parseTSFromNumberOrTime; tx_read_ts deliberately permits datetime syntax only.
pub fn parse_read_timestamp(
    value: &str,
    zone: &tidb_datatype::SessionTimeZone,
    numeric: bool,
) -> Result<u64, VarError> {
    if value.is_empty() {
        return Ok(0);
    }
    if numeric {
        if let Ok(ts) = value.parse::<u64>() {
            return Ok(ts);
        }
    }
    // Go `parseTSFromTime`: `ParseTime(TypeTimestamp, MaxFsp)` in the
    // session zone, then `GoTime`.
    let mut target = tidb_datatype::FieldType::new(tidb_datatype::FieldTypeCode::Timestamp);
    target.set_decimal(6);
    let conversion = tidb_datatype::ConversionContext::new(
        tidb_datatype::STRICT_FLAGS,
        tidb_datatype::ConversionLocation::from_time_zone(zone),
        &tidb_context::IGNORE_CONVERSION_WARNINGS,
    );
    let parsed = tidb_datatype::Datum::new_string_datum(value)
        .convert_to_in_context(&target, &conversion, zone)
        .map_err(|error| tidb_terror::MysqlError::unknown(error.to_string()))?;
    if let Some(error) = parsed.error {
        return Err(tidb_terror::MysqlError::from_owned_terror(error));
    }
    let tidb_datatype::Datum::Time(time) = parsed.value else {
        unreachable!("a TIMESTAMP conversion yields a time");
    };
    let instant = time
        .core_time()
        .to_datetime(zone)
        .map_err(|error| tidb_terror::MysqlError::unknown(error.to_string()))?;
    Ok(tikv_client::oracle::compose_ts(instant.timestamp_millis(), 0))
}


/// Go `variable.GlobalSystemVariableInitialValue(sv.Name, sv.Value)`: the
/// value bootstrap seeds into `mysql.global_variables` and `SET x = DEFAULT`
/// resolves to.
///
/// `store_is_tikv` is Go's `config.GetGlobalConfig().Store == tikv`, which
/// turns on `tidb_enable_async_commit`/`tidb_enable_1pc`. `in_test` is Go's
/// `intest.InTest`: a test build bootstraps `tidb_mem_oom_action = LOG` and
/// `tidb_enable_auto_analyze = OFF`. `next_gen` is `kerneltype.IsNextGen()`.
pub fn global_system_variable_initial_value(def: &SysVarDef) -> String {
    tidb_vardef::global_sysvar_initial::global_system_variable_initial_value(
        def.name,
        &crate::sysvar::effective_default(def),
        tidb_vardef::global_sysvar_initial::GlobalSysvarEnvironment {
            store_is_tikv: tidb_config::config_tree::config::get_global_config().store.0
                == tidb_config::store::STORE_TYPE_TIKV,
            in_test: tidb_intest::in_test(),
            // Go `kerneltype.IsNextGen()`: a nextgen cluster bootstraps
            // fair locking OFF (TiDB X's storage engine refuses lock-with-
            // conflict) and the STRICT assertion level.
            next_gen: tidb_config_kerneltype::is_next_gen(),
        },
    )
}

/// Go `SysVar.GetGlobalFromHook`: the variable's `GetGlobal` hook, else the
/// stored GLOBAL value.
/// `vardef` is the keyspace's values of the vardef global statics.
pub fn global_get_hook(def: &SysVarDef, vardef: &tidb_vardef::VardefSnapshot, value: String) -> Result<String, VarError> {
    def.get_global_from_hook(vardef).unwrap_or(Ok(value))
}

/// Go `SessionVars.GetRelatedTableForMDL().Store(id, ...)`: records one stored
/// table id on the statement's metadata-lock map.
pub type MdlRelatedTableRecorder = std::sync::Arc<dyn Fn(i64) + Send + Sync>;

/// Go `SysVar.GetSession` bodies (`sysvar.go`): what each of these variables
/// answers from the session's state.
impl SessionVars {
    /// Go `timestamp`'s `GetSession`: an explicit non-default value reads
    /// back verbatim, else the statement's time.
    pub(crate) fn get_session_timestamp(&self) -> Result<String, VarError> {
        Ok(timestamp_hook_value(self.systems.get("timestamp").map(String::as_str)))
    }

    /// Go `warning_count`'s `GetSession`: `s.SysWarningCount`.
    pub(crate) fn get_session_warning_count(&self) -> Result<String, VarError> {
        Ok(self.sys_warning_count.to_string())
    }

    /// Go `error_count`'s `GetSession`: `s.SysErrorCount`.
    pub(crate) fn get_session_error_count(&self) -> Result<String, VarError> {
        Ok(self.sys_error_count.to_string())
    }

    /// Go `last_insert_id`'s and `identity`'s `GetSession`:
    /// `s.StmtCtx.PrevLastInsertID`.
    pub(crate) fn get_session_last_insert_id(&self) -> Result<String, VarError> {
        Ok(self.last_insert_id.to_string())
    }

    /// Go `tidb_current_ts`'s `GetSession`: `s.TxnCtx.StartTS`.
    pub(crate) fn get_session_tidb_current_ts(&self) -> Result<String, VarError> {
        Ok(self.current_tso.value().to_string())
    }

    /// Go `tidb_last_txn_info`'s `GetSession`: `s.LastTxnInfo`.
    pub(crate) fn get_session_tidb_last_txn_info(&self) -> Result<String, VarError> {
        Ok(self.last_txn_info_value())
    }

    /// Go `tidb_last_query_info`'s `GetSession`: `json.Marshal(s.LastQueryInfo)`.
    pub(crate) fn get_session_tidb_last_query_info(&self) -> Result<String, VarError> {
        Ok(self.last_query_info_value())
    }

    /// Go `last_plan_from_cache`'s `GetSession`: `s.PrevFoundInPlanCache`.
    pub(crate) fn get_session_last_plan_from_cache(&self) -> Result<String, VarError> {
        Ok(bool_to_on_off(self.prev_found_in_plan_cache).to_owned())
    }

    /// Go `last_plan_from_binding`'s `GetSession`: `s.PrevFoundInBinding`.
    pub(crate) fn get_session_last_plan_from_binding(&self) -> Result<String, VarError> {
        Ok(bool_to_on_off(self.prev_found_in_binding).to_owned())
    }

    /// Go `rand_seed1`'s `SetSession`: `s.Rng.SetSeed1(uint32(
    /// tidbOptPositiveInt32(val, 0)))` (validation has already clamped the
    /// value into `0..=MaxInt32`).
    pub(crate) fn set_session_rand_seed1(&mut self, value: &str) -> Result<(), VarError> {
        self.rng.set_seed1(value.parse::<u32>().unwrap_or(0));
        Ok(())
    }

    /// Go `rand_seed2`'s `SetSession`.
    pub(crate) fn set_session_rand_seed2(&mut self, value: &str) -> Result<(), VarError> {
        self.rng.set_seed2(value.parse::<u32>().unwrap_or(0));
        Ok(())
    }

    /// Go `rand_seed1`'s and `rand_seed2`'s `GetSession`: always `"0"`; the
    /// seed SET feeds the session's generator (`s.Rng`).
    pub(crate) fn get_session_rand_seed(&self) -> Result<String, VarError> {
        Ok("0".to_owned())
    }

    /// Go `tidb_last_ddl_info`'s `GetSession`: `json.Marshal(s.LastDDLInfo)`.
    pub(crate) fn get_session_tidb_last_ddl_info(&self) -> Result<String, VarError> {
        Ok(self.last_ddl_info_value())
    }

    /// Go `tidb_last_plan_replayer_token`'s `GetSession`:
    /// `s.LastPlanReplayerToken`.
    pub(crate) fn get_session_tidb_last_plan_replayer_token(&self) -> Result<String, VarError> {
        Ok(self.last_plan_replayer_token.clone())
    }

    /// Go `last_sql_use_alloc`'s `GetSession`: `s.preUseChunkAlloc`.
    pub(crate) fn get_session_last_sql_use_alloc(&self) -> Result<String, VarError> {
        Ok(bool_to_on_off(self.pre_use_chunk_alloc).to_owned())
    }

    /// Go `s.systems[name]`: the value stored for a session variable, which a
    /// `GetSession` hook may answer differently.
    #[must_use]
    pub fn stored_session_value(&self, name: &str) -> Option<&str> {
        self.systems.get(name).map(String::as_str)
    }
}

pub(crate) use tidb_vardef::option_values::bool_to_on_off;

/// Go `SysVar.SetSession` bodies: each variable's typed session field, set
/// from the value about to be stored (`sysvar.go`).
impl SessionVars {
    /// Go's charset `SetSession`: the charset's default collation becomes
    /// the paired collation variable's value.
    fn pair_default_collation(&mut self, collation_var: &'static str, value: &str) {
        if let Ok(charset) = tidb_charset::get_charset_info(value) {
            self.systems.insert(collation_var.to_owned(), charset.default_collation.to_owned());
            self.note_system_change(collation_var);
        }
    }

    /// Go's collation `SetSession`: the collation's charset becomes the
    /// paired charset variable's value.
    fn pair_owning_charset(&mut self, charset_var: &'static str, value: &str) {
        if let Ok(collation) = tidb_charset::get_collation_by_name(value) {
            self.systems.insert(charset_var.to_owned(), collation.charset_name.to_owned());
            self.note_system_change(charset_var);
        }
    }

    /// Go `character_set_connection`'s `SetSession`.
    pub(crate) fn set_session_character_set_connection(&mut self, value: &str) -> Result<(), VarError> {
        self.pair_default_collation("collation_connection", value);
        Ok(())
    }

    /// Go `character_set_database`'s `SetSession`.
    pub(crate) fn set_session_character_set_database(&mut self, value: &str) -> Result<(), VarError> {
        self.pair_default_collation("collation_database", value);
        Ok(())
    }

    /// Go `character_set_server`'s `SetSession`.
    pub(crate) fn set_session_character_set_server(&mut self, value: &str) -> Result<(), VarError> {
        self.pair_default_collation("collation_server", value);
        Ok(())
    }

    /// Go `collation_connection`'s `SetSession`.
    pub(crate) fn set_session_collation_connection(&mut self, value: &str) -> Result<(), VarError> {
        self.pair_owning_charset("character_set_connection", value);
        Ok(())
    }

    /// Go `collation_database`'s `SetSession`.
    pub(crate) fn set_session_collation_database(&mut self, value: &str) -> Result<(), VarError> {
        self.pair_owning_charset("character_set_database", value);
        Ok(())
    }

    /// Go `collation_server`'s `SetSession`.
    pub(crate) fn set_session_collation_server(&mut self, value: &str) -> Result<(), VarError> {
        self.pair_owning_charset("character_set_server", value);
        Ok(())
    }

    /// Go `tx_isolation_one_shot`'s `SetSession`.
    pub(crate) fn set_session_tx_isolation_one_shot(&mut self, value: &str) -> Result<(), VarError> {
        self.txn_isolation_level_one_shot = (TxnIsolationLevelOneShotState::Set, value.to_owned());
        Ok(())
    }

    /// Go `tidb_snapshot`'s `SetSession`.
    pub(crate) fn set_session_tidb_snapshot(&mut self, value: &str) -> Result<(), VarError> {
        let ts = parse_read_timestamp(value, &self.time_zone, true)?;
        self.snapshot_ts = ts;
        if !value.is_empty() {
            self.set_txn_read_ts(0);
        }
        Ok(())
    }

    /// Go `tx_read_ts`'s `SetSession`.
    pub(crate) fn set_session_tx_read_ts(&mut self, value: &str) -> Result<(), VarError> {
        let ts = parse_read_timestamp(value, &self.time_zone, false)?;
        self.set_txn_read_ts(ts);
        if !value.is_empty() {
            self.snapshot_ts = 0;
        }
        Ok(())
    }

    /// Go `sql_mode`'s `SetSession`.
    pub(crate) fn set_session_sql_mode(&mut self, value: &str) -> Result<(), VarError> {
        self.sql_mode = tidb_mysql::get_sql_mode(value)
            .map_err(|error| tidb_terror::MysqlError::unknown(error.to_string()))?;
        Ok(())
    }

    /// Go `tidb_opt_fix_control`'s `SetSession`.
    pub(crate) fn set_session_tidb_opt_fix_control(&mut self, value: &str) -> Result<(), VarError> {
        self.optimizer_fix_control = OptimizerFixControl::parse(value)
            .map_err(|error| tidb_terror::MysqlError::unknown(error.to_string()))?
            .0;
        Ok(())
    }

    /// Go `tidb_dml_type`'s `SetSession`.
    pub(crate) fn set_session_tidb_dml_type(&mut self, value: &str) -> Result<(), VarError> {
        if !value.eq_ignore_ascii_case("standard") && !value.eq_ignore_ascii_case("bulk") {
            return Err(tidb_terror::MysqlError::unknown(format!("unsupport DML type: {value}")));
        }
        self.bulk_dml_enabled = value.eq_ignore_ascii_case("bulk");
        Ok(())
    }

    /// Go `autocommit`'s `SetSession`.
    pub(crate) fn set_session_autocommit(&mut self, value: &str) -> Result<(), VarError> {
        let is_autocommit = tidb_vardef::option_values::tidb_opt_on(value);
        // Implicitly commit the possible ongoing transaction if mode is
        // changed from off to on.
        if !self.autocommit && is_autocommit {
            self.set_in_txn(false);
        }
        self.autocommit = is_autocommit;
        Ok(())
    }

    /// Go `max_allowed_packet`'s `SetSession`.
    pub(crate) fn set_session_max_allowed_packet(&mut self, value: &str) -> Result<(), VarError> {
        self.max_allowed_packet = crate::varsutil::parse_uint(value).map_err(VarError::unknown)?;
        Ok(())
    }

    /// Go `max_allowed_packet`'s `GetSession`.
    pub(crate) fn get_session_max_allowed_packet(&self) -> Result<String, VarError> {
        Ok(self.max_allowed_packet.to_string())
    }

    /// Go `tidb_request_source_type`'s `SetSession`.
    pub(crate) fn set_session_tidb_request_source_type(&mut self, value: &str) -> Result<(), VarError> {
        value.clone_into(&mut self.explicit_request_source_type);
        Ok(())
    }

    /// Go `tidb_request_source_type`'s `GetSession`.
    pub(crate) fn get_session_tidb_request_source_type(&self) -> Result<String, VarError> {
        Ok(self.explicit_request_source_type.clone())
    }

    /// Go `tidb_scatter_region`'s `SetSession`.
    pub(crate) fn set_session_tidb_scatter_region(&mut self, value: &str) -> Result<(), VarError> {
        value.clone_into(&mut self.scatter_region);
        Ok(())
    }

    /// Go `tidb_scatter_region`'s `GetSession`.
    pub(crate) fn get_session_tidb_scatter_region(&self) -> Result<String, VarError> {
        Ok(self.scatter_region.clone())
    }

    /// Go `tidb_enable_plan_replayer_continuous_capture`'s `SetSession`.
    pub(crate) fn set_session_tidb_enable_plan_replayer_continuous_capture(&mut self, value: &str) -> Result<(), VarError> {
        self.enable_plan_replayed_continues_capture = tidb_vardef::option_values::tidb_opt_on(value);
        Ok(())
    }

    /// Go `tidb_enable_plan_replayer_continuous_capture`'s `GetSession`.
    pub(crate) fn get_session_tidb_enable_plan_replayer_continuous_capture(&self) -> Result<String, VarError> {
        Ok(bool_to_on_off(self.enable_plan_replayed_continues_capture).to_owned())
    }

    /// Go `tidb_enable_plan_replayer_capture`'s `SetSession`.
    pub(crate) fn set_session_tidb_enable_plan_replayer_capture(&mut self, value: &str) -> Result<(), VarError> {
        self.enable_plan_replayer_capture = tidb_vardef::option_values::tidb_opt_on(value);
        Ok(())
    }

    /// Go `tidb_enable_plan_replayer_capture`'s `GetSession`.
    pub(crate) fn get_session_tidb_enable_plan_replayer_capture(&self) -> Result<String, VarError> {
        Ok(bool_to_on_off(self.enable_plan_replayer_capture).to_owned())
    }

    /// Go `group_concat_max_len`'s `SetSession`.
    pub(crate) fn set_session_group_concat_max_len(&mut self, value: &str) -> Result<(), VarError> {
        self.group_concat_max_len = crate::varsutil::parse_uint(value).map_err(VarError::unknown)?;
        Ok(())
    }

    /// Go `group_concat_max_len`'s `GetSession`.
    pub(crate) fn get_session_group_concat_max_len(&self) -> Result<String, VarError> {
        Ok(self.group_concat_max_len.to_string())
    }

    /// Go `tidb_partition_prune_mode`'s `GetSession`.
    pub(crate) fn get_session_tidb_partition_prune_mode(&self) -> Result<String, VarError> {
        Ok(self.partition_prune_mode.clone())
    }

    /// Go `tidb_partition_prune_mode`'s `SetSession` store.
    pub fn store_partition_prune_mode(&mut self, mode: String) {
        self.partition_prune_mode = mode;
    }

    /// Go `tidb_enable_inl_join_inner_multi_pattern`'s `SetSession`.
    pub(crate) fn set_session_tidb_enable_inl_join_inner_multi_pattern(&mut self, value: &str) -> Result<(), VarError> {
        self.enable_inl_join_inner_multi_pattern = tidb_vardef::option_values::tidb_opt_on(value);
        Ok(())
    }

    /// Go `tidb_enable_inl_join_inner_multi_pattern`'s `GetSession`.
    pub(crate) fn get_session_tidb_enable_inl_join_inner_multi_pattern(&self) -> Result<String, VarError> {
        Ok(bool_to_on_off(self.enable_inl_join_inner_multi_pattern).to_owned())
    }

    /// Go `tiflash_replica_read`'s `SetSession`.
    pub(crate) fn set_session_tiflash_replica_read(&mut self, value: &str) -> Result<(), VarError> {
        self.tiflash_replica_read = tidb_tiflash::get_tiflash_replica_read_by_str(value);
        Ok(())
    }

    /// Go `tiflash_replica_read`'s `GetSession`.
    pub(crate) fn get_session_tiflash_replica_read(&self) -> Result<String, VarError> {
        Ok(tidb_tiflash::get_tiflash_replica_read(self.tiflash_replica_read).to_owned())
    }

    /// Go `tidb_session_alias`'s `SetSession`.
    pub(crate) fn set_session_tidb_session_alias(&mut self, value: &str) -> Result<(), VarError> {
        value.clone_into(&mut self.session_alias);
        Ok(())
    }

    /// Go `tidb_session_alias`'s `GetSession`.
    pub(crate) fn get_session_tidb_session_alias(&self) -> Result<String, VarError> {
        Ok(self.session_alias.clone())
    }

    /// Go `tidb_slow_log_rules`'s `SetSession`: `ParseSessionSlowLogRules`.
    pub(crate) fn set_session_tidb_slow_log_rules(&mut self, value: &str) -> Result<(), VarError> {
        self.slow_log_rules = crate::slow_log_rules::session_rules(value).map_err(VarError::unknown)?;
        Ok(())
    }

    /// Go `tidb_slow_log_rules`'s `GetSession`.
    pub(crate) fn get_session_tidb_slow_log_rules(&self) -> Result<String, VarError> {
        Ok(self.slow_log_rules.clone())
    }

    /// Go `tidb_max_keys_read`'s `SetSession`.
    pub(crate) fn set_session_tidb_max_keys_read(&mut self, value: &str) -> Result<(), VarError> {
        self.max_keys_read = crate::varsutil::tidb_opt_uint64(value, 0);
        Ok(())
    }

    /// Go `tidb_dml_max_execution_time`'s `SetSession`.
    pub(crate) fn set_session_tidb_dml_max_execution_time(&mut self, value: &str) -> Result<(), VarError> {
        let timeout_ms = crate::varsutil::tidb_opt_positive_int32(value, tidb_vardef::defaults::DEF_TIDB_DML_MAX_EXECUTION_TIME);
        self.dml_max_execution_time = u64::try_from(timeout_ms).unwrap_or(0);
        Ok(())
    }

    /// Go `tidb_enable_shared_lock_upgrade`'s `SetSession`.
    pub(crate) fn set_session_tidb_enable_shared_lock_upgrade(&mut self, value: &str) -> Result<(), VarError> {
        self.enable_shared_lock_upgrade = tidb_vardef::option_values::tidb_opt_on(value);
        Ok(())
    }

    /// Go `tidb_rc_write_check_ts`'s `SetSession`.
    pub(crate) fn set_session_tidb_rc_write_check_ts(&mut self, value: &str) -> Result<(), VarError> {
        self.rc_write_check_ts = tidb_vardef::option_values::tidb_opt_on(value);
        Ok(())
    }

    /// Go `tidb_guarantee_linearizability`'s `SetSession`.
    pub(crate) fn set_session_tidb_guarantee_linearizability(&mut self, value: &str) -> Result<(), VarError> {
        self.guarantee_linearizability = tidb_vardef::option_values::tidb_opt_on(value);
        Ok(())
    }

    /// Go `tidb_enable_reuse_chunk`'s `SetSession`.
    pub(crate) fn set_session_tidb_enable_reuse_chunk(&mut self, value: &str) -> Result<(), VarError> {
        self.enable_reuse_chunk = tidb_vardef::option_values::tidb_opt_on(value);
        Ok(())
    }

    /// Go `tidb_enable_external_ts_read`'s `SetSession`.
    pub(crate) fn set_session_tidb_enable_external_ts_read(&mut self, value: &str) -> Result<(), VarError> {
        self.enable_external_ts_read = tidb_vardef::option_values::tidb_opt_on(value);
        Ok(())
    }

    /// Go `tidb_store_batch_size`'s `SetSession`.
    pub(crate) fn set_session_tidb_store_batch_size(&mut self, value: &str) -> Result<(), VarError> {
        self.store_batch_size = crate::vars_typed::parse_store_batch_size(value);
        Ok(())
    }

    /// Go `foreign_key_checks`' Validation, run for SET SESSION and SET GLOBAL.
    pub(crate) fn set_foreign_key_checks(&mut self, value: &str) -> Result<(), VarError> {
        self.foreign_key_checks = tidb_vardef::option_values::tidb_opt_on(value);
        self.generation += 1;
        Ok(())
    }

    /// Go `max_execution_time`'s `SetSession`.
    pub(crate) fn set_session_max_execution_time(&mut self, value: &str) -> Result<(), VarError> {
        self.max_execution_time = crate::varsutil::tidb_opt_positive_int32(value, 0) as u64;
        Ok(())
    }

    /// Go `time_zone`'s `SetSession`.
    pub(crate) fn set_session_time_zone(&mut self, value: &str) -> Result<(), VarError> {
        self.time_zone = resolve_session_time_zone_value(value);
        Ok(())
    }

    /// Go `sql_select_limit`'s `SetSession`.
    pub(crate) fn set_session_sql_select_limit(&mut self, value: &str) -> Result<(), VarError> {
        self.select_limit = crate::varsutil::parse_uint(value).map_err(VarError::unknown)?;
        Ok(())
    }

    /// Go `tidb_opt_selectivity_factor`'s `SetSession`.
    pub(crate) fn set_session_tidb_opt_selectivity_factor(&mut self, value: &str) -> Result<(), VarError> {
        self.selectivity_factor = crate::varsutil::tidb_opt_float64(value, tidb_vardef::defaults::DEF_OPT_SELECTIVITY_FACTOR);
        Ok(())
    }

    /// Go `tidb_multi_statement_mode`'s `SetSession`.
    pub(crate) fn set_session_tidb_multi_statement_mode(&mut self, value: &str) -> Result<(), VarError> {
        self.multi_statement_mode = match value {
            "ON" => 1,
            "WARN" => 2,
            _ => 0,
        };
        Ok(())
    }

    /// Go `tidb_enable_prepared_plan_cache`'s `SetSession`.
    pub(crate) fn set_session_tidb_enable_prepared_plan_cache(&mut self, value: &str) -> Result<(), VarError> {
        self.enable_prepared_plan_cache = value == "ON";
        Ok(())
    }

    /// Go `tidb_enable_shared_lock_promotion`'s `SetSession`.
    pub(crate) fn set_session_tidb_enable_shared_lock_promotion(&mut self, value: &str) -> Result<(), VarError> {
        self.shared_lock_promotion = value == "ON";
        Ok(())
    }

    /// Go `tidb_enable_window_function`'s `SetSession`.
    pub(crate) fn set_session_tidb_enable_window_function(&mut self, value: &str) -> Result<(), VarError> {
        self.enable_window_function = value == "ON";
        Ok(())
    }

    /// Go `tidb_mview_enable`'s `SetSession`.
    pub(crate) fn set_session_tidb_mview_enable(&mut self, value: &str) -> Result<(), VarError> {
        self.enable_mview = value == "ON";
        Ok(())
    }

    /// Go `tidb_enable_full_outer_join`'s `SetSession`.
    pub(crate) fn set_session_tidb_enable_full_outer_join(&mut self, value: &str) -> Result<(), VarError> {
        self.enable_full_outer_join = value == "ON";
        Ok(())
    }

    /// Go `tidb_redact_log`'s `SetSession`.
    pub(crate) fn set_session_tidb_redact_log(&mut self, value: &str) -> Result<(), VarError> {
        value.clone_into(&mut self.enable_redact_log);
        Ok(())
    }

    /// Go `tidb_constraint_check_in_place_pessimistic`'s `SetSession`.
    pub(crate) fn set_session_tidb_constraint_check_in_place_pessimistic(&mut self, value: &str) -> Result<(), VarError> {
        // Go counts every lazy setting.
        let on = tidb_vardef::option_values::tidb_opt_on(value);
        if !on {
            tidb_metrics::session::LAZY_PESSIMISTIC_UNIQUE_CHECK_SET_COUNT.inc();
        }
        self.constraint_check_in_place_pessimistic = on;
        Ok(())
    }

    /// Go `tidb_query_cop_store_limit`'s `SetSession`.
    pub(crate) fn set_session_tidb_query_cop_store_limit(&mut self, value: &str) -> Result<(), VarError> {
        self.query_cop_store_limit = crate::varsutil::tidb_opt_int64(value, tidb_vardef::defaults::DEF_TIDB_QUERY_COP_STORE_LIMIT);
        Ok(())
    }

    /// Go `tidb_max_bytes_before_tiflash_external_join`'s `SetSession`.
    pub(crate) fn set_session_tidb_max_bytes_before_tiflash_external_join(&mut self, value: &str) -> Result<(), VarError> {
        self.ti_flash_max_bytes_before_ext_join = crate::varsutil::tidb_opt_int64(value, tidb_vardef::defaults::DEF_TIFLASH_MAX_BYTES_BEFORE_EXTERNAL_JOIN);
        Ok(())
    }

    /// Go `tidb_max_bytes_before_tiflash_external_group_by`'s `SetSession`.
    pub(crate) fn set_session_tidb_max_bytes_before_tiflash_external_group_by(&mut self, value: &str) -> Result<(), VarError> {
        self.ti_flash_max_bytes_before_ext_agg = crate::varsutil::tidb_opt_int64(value, tidb_vardef::defaults::DEF_TIFLASH_MAX_BYTES_BEFORE_EXTERNAL_GROUP_BY);
        Ok(())
    }

    /// Go `tidb_max_bytes_before_tiflash_external_sort`'s `SetSession`.
    pub(crate) fn set_session_tidb_max_bytes_before_tiflash_external_sort(&mut self, value: &str) -> Result<(), VarError> {
        self.ti_flash_max_bytes_before_ext_sort = crate::varsutil::tidb_opt_int64(value, tidb_vardef::defaults::DEF_TIFLASH_MAX_BYTES_BEFORE_EXTERNAL_SORT);
        Ok(())
    }

    /// Go `tiflash_mem_quota_query_per_node`'s `SetSession`.
    /// Go `tidb_mem_quota_query`'s `SetSession`: `s.MemQuotaQuery =
    /// TidbOptInt64(val, DefTiDBMemQuotaQuery)`; the session tracker's limit
    /// (`s.MemTracker.SetBytesLimit`) is taken from it when each statement
    /// starts.
    pub(crate) fn set_session_tidb_opt_tiflash_concurrency_factor(
        &mut self,
        value: &str,
    ) -> Result<(), VarError> {
        self.cop_tiflash_concurrency_factor = crate::varsutil::tidb_opt_float64(
            value,
            tidb_vardef::defaults::DEF_OPT_TIFLASH_CONCURRENCY_FACTOR,
        );
        Ok(())
    }

    /// Go `TiDBSchemaCacheSize`'s `SetGlobal`: a size that differs from the
    /// live one goes through `ChangeSchemaCacheSize` (the domain's, here the
    /// node-registered function) before it is published.
    pub(crate) fn set_global_tidb_schema_cache_size(&mut self, value: &str) -> Result<(), VarError> {
        let bytes = crate::varsutil::parse_byte_size(value)
            .map(|(bytes, _)| bytes)
            .or_else(|| value.parse::<u64>().ok());
        if bytes != Some(tidb_vardef::SCHEMA_CACHE_SIZE.load(std::sync::atomic::Ordering::Acquire)) {
            if let Some(globals) = self.globals.clone() {
                globals.run_set_global_hook(tidb_vardef::tidb_vars::TIDB_SCHEMA_CACHE_SIZE, value)?;
            }
        }
        // Go: `vardef.SchemaCacheSize.Store(bt)`,
        // `vardef.SchemaCacheSizeOriginText.Store(str)`.
        tidb_vardef::SCHEMA_CACHE_SIZE.store(
            bytes.unwrap_or(tidb_vardef::defaults::DEF_TIDB_SCHEMA_CACHE_SIZE as u64),
            std::sync::atomic::Ordering::SeqCst,
        );
        *tidb_vardef::SCHEMA_CACHE_SIZE_ORIGIN_TEXT
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = value.to_owned();
        Ok(())
    }

    /// Go `TiDBGCMaxWaitTime`'s `SetGlobal`:
    /// `vardef.GCMaxWaitTime.Store(TidbOptInt64(val, DefTiDBGCMaxWaitTime))`.
    pub(crate) fn set_global_tidb_gc_max_wait_time(&mut self, value: &str) -> Result<(), VarError> {
        tidb_vardef::GC_MAX_WAIT_TIME.store(
            crate::varsutil::tidb_opt_int64(value, tidb_vardef::defaults::DEF_TIDB_GC_MAX_WAIT_TIME),
            std::sync::atomic::Ordering::SeqCst,
        );
        Ok(())
    }

    /// Go `TiDBRedactLog`'s `SetGlobal`: `s.EnableRedactLog = val`.
    pub(crate) fn set_global_tidb_redact_log(&mut self, value: &str) -> Result<(), VarError> {
        self.set_enable_redact_log(value.to_owned());
        // NOTE: switch of errors is a singleton, thus we can not set it for
        // different sessions (Go `errors.RedactLogEnabled.Store(val)`).
        tidb_mysql::errors::set_redaction_mode(match value {
            "ON" => tidb_mysql::errors::RedactionMode::Enabled,
            "MARKER" => tidb_mysql::errors::RedactionMode::Marker,
            _ => tidb_mysql::errors::RedactionMode::Disabled,
        });
        // client-go reads the same singleton (`util/redact.NeedRedact`).
        tikv_client::redact::set_redact_log_mode(value);
        Ok(())
    }

    pub(crate) fn set_session_tidb_mem_quota_query(&mut self, value: &str) -> Result<(), VarError> {
        self.mem_quota_query =
            crate::varsutil::tidb_opt_int64(value, tidb_vardef::defaults::DEF_TIDB_MEM_QUOTA_QUERY);
        Ok(())
    }

    pub(crate) fn set_session_tiflash_mem_quota_query_per_node(&mut self, value: &str) -> Result<(), VarError> {
        self.ti_flash_mem_quota_query_per_node = crate::varsutil::tidb_opt_int64(value, tidb_vardef::defaults::DEF_TIFLASH_MEM_QUOTA_QUERY_PER_NODE);
        Ok(())
    }

    /// Go `tiflash_query_spill_ratio`'s `SetSession`.
    pub(crate) fn set_session_tiflash_query_spill_ratio(&mut self, value: &str) -> Result<(), VarError> {
        self.ti_flash_query_spill_ratio = crate::varsutil::tidb_opt_float64(value, tidb_vardef::defaults::DEF_TIFLASH_QUERY_SPILL_RATIO);
        Ok(())
    }

    /// Go `tidb_pessimistic_txn_fair_locking`'s `SetSession`.
    pub(crate) fn set_session_tidb_pessimistic_txn_fair_locking(&mut self, value: &str) -> Result<(), VarError> {
        self.pessimistic_transaction_fair_locking = value == "ON";
        Ok(())
    }

    /// Go `tidb_replica_read`'s `SetSession`.
    pub(crate) fn set_session_tidb_replica_read(&mut self, value: &str) -> Result<(), VarError> {
        self.replica_read = Self::replica_read_from_value(Some(value));
        Ok(())
    }

    /// Go `tidb_analyze_store_batch_size`'s `SetSession`.
    pub(crate) fn set_session_tidb_analyze_store_batch_size(&mut self, value: &str) -> Result<(), VarError> {
        self.analyze_store_batch_size = crate::varsutil::tidb_opt_int64(value, tidb_vardef::defaults::DEF_TIDB_ANALYZE_STORE_BATCH_SIZE);
        Ok(())
    }
}


#[cfg(test)]
mod global_initial_value_tests {
    use super::*;

    /// Go `GlobalSystemVariableInitialValue`: async commit and 1PC start ON
    /// only when `config.GetGlobalConfig().Store` is TiKV.
    #[test]
    fn async_commit_and_1pc_start_on_only_over_tikv() {
        use tidb_config::config_tree::config::{restore_func, update_global};
        use tidb_config::store::{StoreType, STORE_TYPE_TIKV, STORE_TYPE_UNISTORE};
        let restore = restore_func();
        let initial = |name| {
            global_system_variable_initial_value(crate::sysvar::get_sys_var(name).expect("registered"))
        };
        for (store, expected) in [(STORE_TYPE_TIKV, "ON"), (STORE_TYPE_UNISTORE, "OFF")] {
            update_global(|config| config.store = StoreType(store.to_owned()));
            assert_eq!(initial("tidb_enable_async_commit"), expected, "{store}");
            assert_eq!(initial("tidb_enable_1pc"), expected, "{store}");
        }
        restore();
    }
}

#[cfg(test)]
mod initial_value_tests {
    /// Go `GlobalSystemVariableInitialValue`'s kernel-type cases: a nextgen
    /// cluster bootstraps fair locking OFF and the STRICT assertion level, a
    /// classic one fair locking ON and FAST.
    #[test]
    fn initial_values_follow_the_kernel_type() {
        let initial = |name: &str| {
            super::global_system_variable_initial_value(crate::sysvar::get_sys_var(name).expect("registered sysvar"))
        };
        let next_gen = tidb_config_kerneltype::is_next_gen();
        assert_eq!(initial("tidb_pessimistic_txn_fair_locking"), if next_gen { "OFF" } else { "ON" });
        assert_eq!(initial("tidb_txn_assertion_level"), if next_gen { "STRICT" } else { "FAST" });
    }
}

#[cfg(test)]
mod typed_session_field_tests {
    use super::SessionVars;
    use tidb_vardef::txn_mode::SessionTxnMode;

    /// Go `timeutil.ParseTimeZone`: an offset is `time.FixedZone("", ofst)`,
    /// a zone without a name.
    #[test]
    fn an_offset_time_zone_has_no_name() {
        let zone = super::resolve_session_time_zone_value("+08:00");
        assert!(
            matches!(&zone, tidb_datatype::SessionTimeZone::Fixed { name, offset_secs: 28800 } if name.is_empty()),
            "{zone:?}"
        );
    }

    /// Go keeps `TxnMode`, `RetryLimit`, `BatchInsert`, `lowResolutionTSO`,
    /// `ReadConsistency` and `PlanCacheStrategy` as typed fields their
    /// `SetSession` hooks write: a `SET` changes them,
    /// and a statement-scoped value restored afterwards brings them back.
    #[test]
    fn typed_fields_follow_set_and_restore() {
        let mut vars = SessionVars::new();
        vars.connection_id = Some(1);
        assert_eq!(vars.txn_mode(), SessionTxnMode::Pessimistic);
        assert_eq!(vars.retry_limit(), 10);
        assert!(!vars.batch_insert());
        assert!(!vars.use_low_resolution_tso());
        assert!(!vars.read_consistency_is_weak());
        assert!(!vars.plan_cache_strategy_is_hint_only());
        assert!(vars.use_plan_baselines());
        assert!(!vars.foreign_key_check_in_shared_lock());
        assert_eq!(vars.idle_transaction_timeout(), 0);

        let saved = [
            vars.snapshot_system("tidb_use_plan_baselines"),
            vars.snapshot_system("tidb_foreign_key_check_in_shared_lock"),
            vars.snapshot_system("tidb_txn_assertion_level"),
            vars.snapshot_system("tidb_idle_transaction_timeout"),
            vars.snapshot_system("tidb_read_consistency"),
            vars.snapshot_system("tidb_plan_cache_strategy"),
            vars.snapshot_system("tidb_txn_mode"),
            vars.snapshot_system("tidb_retry_limit"),
            vars.snapshot_system("tidb_batch_insert"),
            vars.snapshot_system("tidb_low_resolution_tso"),
        ];
        vars.set_system("tidb_txn_mode", "OPTIMISTIC".to_owned()).unwrap();
        vars.set_system("tidb_retry_limit", "3".to_owned()).unwrap();
        vars.set_system("tidb_batch_insert", "1".to_owned()).unwrap();
        vars.set_system("tidb_low_resolution_tso", "ON".to_owned()).unwrap();
        vars.set_system("tidb_read_consistency", "weak".to_owned()).unwrap();
        vars.set_system("tidb_plan_cache_strategy", "hint_only".to_owned()).unwrap();
        assert!(vars.read_consistency_is_weak());
        assert!(vars.plan_cache_strategy_is_hint_only());
        let default_assertion = vars.assertion_level();
        vars.set_system("tidb_use_plan_baselines", "OFF".to_owned()).unwrap();
        vars.set_system("tidb_foreign_key_check_in_shared_lock", "1".to_owned()).unwrap();
        vars.set_system("tidb_txn_assertion_level", "STRICT".to_owned()).unwrap();
        vars.set_system("tidb_idle_transaction_timeout", "30".to_owned()).unwrap();
        assert!(!vars.use_plan_baselines());
        assert!(vars.foreign_key_check_in_shared_lock());
        assert_eq!(vars.assertion_level(), crate::varsutil::AssertionLevel::Strict);
        assert_eq!(vars.idle_transaction_timeout(), 30);
        assert_eq!(vars.txn_mode(), SessionTxnMode::Optimistic);
        assert_eq!(vars.retry_limit(), 3);
        assert!(vars.batch_insert());
        assert!(vars.use_low_resolution_tso());
        // `AllowEmptyAll`: the empty mode is optimistic.
        vars.set_system("tidb_txn_mode", "pessimistic".to_owned()).unwrap();
        assert_eq!(vars.txn_mode(), SessionTxnMode::Pessimistic);
        vars.set_system("tidb_txn_mode", String::new()).unwrap();
        assert_eq!(vars.txn_mode(), SessionTxnMode::Optimistic);

        for snapshot in saved {
            vars.restore_system(snapshot);
        }
        assert_eq!(vars.txn_mode(), SessionTxnMode::Pessimistic);
        assert_eq!(vars.retry_limit(), 10);
        assert!(!vars.batch_insert());
        assert!(!vars.use_low_resolution_tso());
        assert!(!vars.read_consistency_is_weak());
        assert!(!vars.plan_cache_strategy_is_hint_only());
        assert!(vars.use_plan_baselines());
        assert!(!vars.foreign_key_check_in_shared_lock());
        assert_eq!(vars.assertion_level(), default_assertion);
        assert_eq!(vars.idle_transaction_timeout(), 0);
    }
}

#[cfg(test)]
mod last_txn_info_lazy_tests {
    use super::LastTxnInfo;
    use std::borrow::Cow;

    #[test]
    fn test_last_txn_info_lazy_committed_json_parity() {
        let info = LastTxnInfo::default();
        info.set_committed(
            Cow::Borrowed("global"),
            100,
            105,
            "1pc",
            false,
            false,
            None,
            false,
            0,
        );
        assert_eq!(
            info.get(),
            r#"{"txn_scope":"global","start_ts":100,"commit_ts":105,"txn_commit_mode":"1pc","async_commit_fallback":false,"one_pc_fallback":false,"pipelined":false,"flush_wait_ms":0}"#
        );

        info.set_committed(
            Cow::Owned(r#"dc"1\a"#.to_owned()),
            200,
            0,
            "async_commit",
            true,
            false,
            Some(r#"write "conflict""#.to_owned()),
            true,
            12,
        );
        assert_eq!(
            info.get(),
            r#"{"txn_scope":"dc\"1\\a","start_ts":200,"commit_ts":0,"txn_commit_mode":"async_commit","async_commit_fallback":true,"one_pc_fallback":false,"error":"write \"conflict\"","pipelined":true,"flush_wait_ms":12}"#
        );
    }
}
