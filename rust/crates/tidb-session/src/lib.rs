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

//! The session: the single entry point that owns catalog state and runs SQL
//! statements through the wired parse -> plan -> execute pipeline.
//!
//! This is the seam of Go's `pkg/session` `session.ExecuteStmt`: one object a
//! client holds, dispatching each statement kind to its executor path.
//!
//! SEED SCOPE: [`Session::run`] dispatches `SELECT` (rows), `INSERT` (affected
//! count), and `CREATE TABLE` over the session's [`SessionExtendedInfoSchema`]. DEFERRED
//! (documented): transactions (autocommit is implicit and immediate --
//! `BEGIN`/`COMMIT`/`ROLLBACK` land with the txnkv integration), session
//! variables (`SET`), prepared statements, the MySQL wire protocol, privileges,
//! and every other statement kind. Statements are currently parsed twice (once
//! here for dispatch, once in the driver's runner) -- a wiring simplification
//! to remove when the driver's runners take parsed statements.

#![recursion_limit = "256"]

// Every test binary runs on jemalloc, as the server binary does.
#[cfg(test)]
use tidb_jemalloc as _;

use tidb_executor::mview::{mview_refresh::MviewRefreshExec as _, mview_show::MviewShowExec as _};
use tidb_executor::stmt_ctx_build::ResetContextOfStmt;
use std::collections::HashMap;
use std::sync::Arc;
use tidb_goruntime::sync::Mutex;
use std::time::Duration;

use tidb_ast::Stmt;
use tidb_datatype::Datum;
use tidb_infoschema::SessionExtendedInfoSchema;
use tidb_driver_error::DriverError;
use tidb_mathutil::MysqlRng;
pub use load_stats_arm::ClientLocalFileReader;
use txn_mode::txn_mode_for_begin;
use tidb_vardef::txn_mode::SessionTxnMode;

/// Go's `privileges` and `expression` package `init`s: they set the
/// extension package's hooks (`extension.RegisterDynamicPrivilege`,
/// `RemoveDynamicPrivilege`, `RegisterExtensionFunc`,
/// `RemoveExtensionFunc`), which a dependency cycle keeps it from calling
/// directly. Go runs them before `main`; here the server's start and a
/// test that sets extensions up run this.
pub fn init_extension_hooks() {
    fn set<F>(slot: &tidb_goruntime::sync::RwLock<Option<F>>, f: F) {
        *slot.write().unwrap_or_else(std::sync::PoisonError::into_inner) = Some(f);
    }
    set(&tidb_extension::REGISTER_DYNAMIC_PRIVILEGE, tidb_privilege::register_dynamic_privilege);
    set(&tidb_extension::REMOVE_DYNAMIC_PRIVILEGE, tidb_privilege::remove_dynamic_privilege);
    set(&tidb_extension::REGISTER_EXTENSION_FUNC, tidb_expr::extension::register_extension_func);
    set(&tidb_extension::REMOVE_EXTENSION_FUNC, tidb_expr::extension::remove_extension_func);
}

/// Go `approxParseSQLTokenCnt`: estimates the token count used to reserve
/// parser memory with the global memory arbitrator.
///
/// This is intentionally not the SQL lexer. It preserves Go's cheap byte
/// scan, including its core-DML admission rule, comment skipping, ten-byte
/// keyword buffer, and treating quoted strings/identifiers as one token.
#[must_use]
pub fn approx_parse_sql_token_cnt(sql: &str) -> i64 {
    const CORE: u8 = 1;
    const BYPASS: u8 = 2;
    const SELECT: u8 = 4;

    fn key_token(keyword: &[u8]) -> u8 {
        match keyword {
            b"select" => SELECT,
            b"from" | b"insert" | b"update" | b"delete" | b"replace" => CORE,
            b"explain" | b"desc" | b"analyze" => BYPASS,
            _ => 0,
        }
    }

    let bytes = sql.as_bytes();
    let mut token_count = 0_i64;
    let mut in_word = false;
    let mut keyword = [0_u8; 10];
    let mut keyword_len = 0_usize;
    let mut hit_core_token = false;
    let mut has_select = false;
    let mut index = 0_usize;

    while index < bytes.len() {
        let original = bytes[index];
        let folded = original.to_ascii_lowercase();
        if folded.is_ascii_lowercase() || folded.is_ascii_digit() || folded == b'_' {
            in_word = true;
            if !hit_core_token && keyword_len < keyword.len() {
                keyword[keyword_len] = folded;
                keyword_len += 1;
            }
            index += 1;
            continue;
        }

        if in_word {
            in_word = false;
            token_count += 1;
            if !hit_core_token {
                let token = key_token(&keyword[..keyword_len]);
                if token & SELECT != 0 {
                    has_select = true;
                } else if token & CORE != 0 {
                    hit_core_token = true;
                } else if token & BYPASS == 0 && !has_select {
                    return 0;
                }
                keyword_len = 0;
            }
        }

        if original == b'/' && bytes.get(index + 1) == Some(&b'*') {
            index += 2;
            while index + 1 < bytes.len() && !(bytes[index] == b'*' && bytes[index + 1] == b'/') {
                index += 1;
            }
            index = (index + 2).min(bytes.len());
            continue;
        }
        if original == b'-' && bytes.get(index + 1) == Some(&b'-') {
            index += 2;
            while index < bytes.len() && bytes[index] != b'\n' {
                index += 1;
            }
            index += usize::from(index < bytes.len());
            continue;
        }
        if original == b'#' {
            index += 1;
            while index < bytes.len() && bytes[index] != b'\n' {
                index += 1;
            }
            index += usize::from(index < bytes.len());
            continue;
        }
        if original == b'\'' || original == b'"' {
            let quote = original;
            index += 1;
            while index < bytes.len() && bytes[index] != quote {
                if bytes[index] == b'\\' && index + 1 < bytes.len() {
                    index += 1;
                }
                index += 1;
            }
            index += usize::from(index < bytes.len());
            token_count += 1;
            continue;
        }
        if original == b'`' {
            index += 1;
            while index < bytes.len() && bytes[index] != b'`' {
                if bytes[index] == b'\\' && index + 1 < bytes.len() {
                    index += 1;
                }
                index += 1;
            }
            index += usize::from(index < bytes.len());
            token_count += 1;
            continue;
        }
        if original == b'?' {
            token_count += 1;
        }
        index += 1;
    }

    if in_word {
        token_count += 1;
    }
    if hit_core_token {
        token_count
    } else {
        0
    }
}

/// Go `approxCompilePlanTokenCnt`: estimates the token count of normalized
/// SQL used to reserve optimizer memory.
#[must_use]
pub fn approx_compile_plan_token_cnt(sql: &str, has_select: bool) -> i64 {
    const FROM: &str = "from";

    let mut token_count = 0_i64;
    let mut token_len = 0_usize;
    let mut has_select_from = false;
    for (index, character) in sql.char_indices() {
        if character.is_ascii_lowercase()
            || character.is_ascii_digit()
            || matches!(character, '_' | '`' | '.')
        {
            token_len += character.len_utf8();
            continue;
        }
        if token_len > 0 {
            token_count += 1;
            if has_select
                && !has_select_from
                && token_len == FROM.len()
                && &sql[index - token_len..index] == FROM
            {
                has_select_from = true;
            }
            token_len = 0;
        }
        if character == '?' {
            token_count += 1;
        }
    }
    if token_len > 0 {
        token_count += 1;
    }
    if has_select && !has_select_from {
        0
    } else {
        token_count
    }
}

/// The result of running one statement.
#[derive(Debug, PartialEq)]
pub enum StmtResult {
    /// A query's result rows.
    Rows(Vec<Vec<Datum>>),
    /// A DML statement's affected-row count.
    Affected(u64),
    /// A DDL statement completed (`false` = `IF NOT EXISTS` no-op).
    Done(bool),
}

use tidb_executor::StmtOutput;
use tidb_ddl::ddl_history::DdlJobHistoryStore;
use tidb_kv::lock_waits::DataLockWaitsProvider;



use tidb_stats_handle_usage_predicatecolumn::cluster_predicate_column::ColumnStatsUsageProvider;

use tidb_stats_handle_autoanalyze::analyze_jobs::AnalyzeStatusProvider;


/// The cluster's BDR role, Go's meta key `BDRRole`, where a front end keeps
/// it in a shared store rather than in its own catalog.
use tidb_domain_core::domain::GlobalIdGenerator;

use tidb_meta::BdrRoleStore;

use tidb_stats_handle_storage::table_size_stats::TableStorageStatsProvider;
use tidb_executor::stmt_ctx_build::ResultMaterializationAuthority;



/// A process-wide catalog shared by every session, as Go's domain-owned
/// `infoschema` is shared by every session of a TiDB instance.
#[derive(Clone)]
pub struct SharedCatalog {
    catalog: Arc<Mutex<SessionExtendedInfoSchema>>,
    /// Go `domain.Domain`'s instance plan cache owner, shared by every
    /// session opened over this catalog; cluster servers install their own
    /// on each session instead.
    plan_cache_invalidation: Arc<tidb_executor::PlanCacheInvalidation>,
    /// Go `domain.Domain`'s statistics handle, shared by every session over
    /// this catalog.
    stats_handle: Arc<Mutex<Arc<tidb_stats_handle::StatsHandle>>>,
}

impl SharedCatalog {
    /// A domain over `catalog` with a fresh plan-cache owner.
    #[must_use]
    pub fn new(catalog: SessionExtendedInfoSchema) -> Self {
        Self {
            catalog: Arc::new(Mutex::new(catalog)),
            plan_cache_invalidation: Arc::default(),
            stats_handle: Arc::default(),
        }
    }

    /// The domain's statistics handle.
    #[must_use]
    pub fn stats_handle(&self) -> Arc<tidb_stats_handle::StatsHandle> {
        Arc::clone(
            &self
                .stats_handle
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
        )
    }

    /// Installs the hosting domain's statistics handle for every session
    /// over this catalog.
    pub fn set_stats_handle(&self, handle: Arc<tidb_stats_handle::StatsHandle>) {
        *self
            .stats_handle
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = handle;
    }

    /// Locks the catalog image.
    #[track_caller]
    pub fn lock(&self) -> std::sync::LockResult<tidb_goruntime::sync::MutexGuard<'_, SessionExtendedInfoSchema>> {
        self.catalog.lock()
    }

    /// The plan-cache owner every session over this catalog shares.
    #[must_use]
    pub fn plan_cache_invalidation(&self) -> Arc<tidb_executor::PlanCacheInvalidation> {
        Arc::clone(&self.plan_cache_invalidation)
    }

    /// The catalog image's own handle, for registries keyed by identity.
    pub(crate) fn inner(&self) -> &Arc<Mutex<SessionExtendedInfoSchema>> {
        &self.catalog
    }

    /// Whether both handles are the same domain.
    #[must_use]
    pub fn ptr_eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.catalog, &other.catalog)
    }
}

/// Go `domainMap`: one domain-level catalog authority per storage UUID.
///
/// A server can use this registry when opening sessions for more than one
/// keyspace. Looking up `None` preserves the plugin-facing Go contract: reuse
/// any available domain, or return [`NoAvailableDomain`] when the process has
/// not opened one yet.
#[derive(Default)]
pub struct DomainMap {
    domains: Mutex<HashMap<String, Arc<tidb_domain_core::domain::Domain>>>,
}

/// A nil-store lookup found no domain that could be reused.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct NoAvailableDomain;

impl std::fmt::Display for NoAvailableDomain {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("can not find available domain for a nil store")
    }
}

impl std::error::Error for NoAvailableDomain {}

impl DomainMap {
    /// Go `domainMap.Get`: the domain of the store `store_uuid` names, booted
    /// by `open` the first time the store is asked for.
    ///
    /// `None` never creates an entry. It returns an existing one when
    /// available, matching the enterprise-plugin compatibility path in Go.
    pub fn get(
        &self,
        store_uuid: Option<&str>,
        open: impl FnOnce() -> Arc<tidb_domain_core::domain::Domain>,
    ) -> Result<Arc<tidb_domain_core::domain::Domain>, NoAvailableDomain> {
        let mut domains = self
            .domains
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let Some(store_uuid) = store_uuid else {
            return domains.values().next().cloned().ok_or(NoAvailableDomain);
        };
        Ok(Arc::clone(
            domains.entry(store_uuid.to_owned()).or_insert_with(open),
        ))
    }
}

/// A session: runs statements against a catalog shared with its peers.
///
/// Go sessions borrow the process's schema state rather than owning private
/// copies, so a table one connection creates is visible to the others. This
/// mirrors that with a shared, mutex-guarded catalog; the statement-level lock
/// stands in for Go's schema-version/lease machinery, which is a separate
/// tier (documented deferral).
use tidb_domain_core::schema_sync::MdlRelatedTableSink;

/// The running statement's metadata-lock mode: Go
/// `tryLockMDLAndUpdateSchemaIfNecessary`'s early return for an autocommit
/// read, its lock, and its internal-session skips (fd418040e3b).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) enum MdlStatementLocks {
    /// The statement records nothing (`IsAutoCommitTxn && IsReadOnly`).
    #[default]
    Off,
    /// The statement locks the tables it binds; an internal session
    /// (`internal`) skips the DDL framework tables.
    Lock { internal: bool, read_only: bool },
    /// A non-pessimistic read-only statement in an internal explicit
    /// transaction skips MDL so long scans (such as TTL scans) do not stall
    /// DDL; the skipped tables are validated by schema delta at commit.
    InternalReadOnlySkip,
}

impl MdlStatementLocks {
    /// Go `tryLockMDLAndUpdateSchemaIfNecessary`'s mode for a statement
    /// that locks: an internal session's read-only statement in a
    /// non-pessimistic, non-bulk transaction skips MDL.
    pub(crate) fn locking(internal: bool, read_only: bool, pessimistic: bool, bulk_dml: bool) -> Self {
        if internal && read_only && !pessimistic && !bulk_dml {
            Self::InternalReadOnlySkip
        } else {
            Self::Lock { internal, read_only }
        }
    }

    /// Whether the table is not locked, recording (`record_skipped`, with its
    /// read-only marker) a skip the commit must validate: internal sessions
    /// do not take MDL on the DDL framework tables (recording a write's
    /// skip), and an internal read-only statement skips the tables it has
    /// not locked already.
    pub(crate) fn skips_lock(
        self,
        ddl_system_table: impl FnOnce() -> bool,
        already_locked: impl FnOnce() -> bool,
        record_skipped: impl FnOnce(bool),
    ) -> bool {
        match self {
            Self::Off => true,
            Self::Lock { internal: true, read_only } => {
                let skips = ddl_system_table();
                if skips && !read_only {
                    record_skipped(false);
                }
                skips
            }
            Self::Lock { internal: false, .. } => false,
            Self::InternalReadOnlySkip => {
                if !already_locked() && !ddl_system_table() {
                    record_skipped(true);
                }
                true
            }
        }
    }
}

/// Go `isDDLSystemTable` (fd418040e3b): the DDL framework tables
/// (`mysql.tidb_ddl_job`, `tidb_ddl_reorg`, `tidb_ddl_history`,
/// `tidb_mdl_info`, `tidb_ddl_notifier`), which the DDL framework and MDL
/// syncer read and write on internal sessions.
pub(crate) fn is_ddl_system_table(db_lower_name: &str, tbl_lower_name: &str) -> bool {
    tidb_metadef::db::is_system_db(db_lower_name)
        && matches!(tbl_lower_name, "tidb_ddl_job" | "tidb_ddl_reorg" | "tidb_ddl_history" | "tidb_mdl_info" | "tidb_ddl_notifier")
}

/// [`is_ddl_system_table`] by the tables' reserved IDs.
pub(crate) fn is_ddl_system_table_id(table_id: i64) -> bool {
    use tidb_metadef::system::*;
    matches!(
        table_id,
        TI_DBDDLJOB_TABLE_ID | TI_DBDDLREORG_TABLE_ID | TI_DBDDLHISTORY_TABLE_ID | TI_DBMDLINFO_TABLE_ID | TI_DBDDLNOTIFIER_TABLE_ID
    )
}

/// Go `session.session`: one connection's variables, transaction and
/// statement state over the node's domain.
pub struct Session {
    /// Go `clientConn.chunkAlloc`: the reusable chunk allocator the session's
    /// statements draw from under `tidb_enable_reuse_chunk`, reset after
    /// each statement (`chunkAlloc.Reset()`).
    chunk_alloc: tidb_chunk::alloc::ChunkAllocator,
    /// Go `StmtCtx.useChunkAlloc`: set by the reuse hook `SetAlloc` wraps the
    /// statement's allocator in, the first time an executor draws from it
    /// while it can still reuse columns.
    use_chunk_alloc: std::sync::Arc<std::sync::atomic::AtomicBool>,
    /// Go `SessionVars.IsAllocValid()` for the running statement: set when
    /// the statement begins (`SetAlloc` under `tidb_enable_reuse_chunk`),
    /// cleared by its planning (`disableReuseChunkIfNeeded`).
    chunk_pool_valid: std::sync::Arc<std::sync::atomic::AtomicBool>,
    /// The running statement's chunk pool (Go `SessionVars.chunkPool`, the
    /// hooked allocator `GetChunkAllocator` returns while it is valid).
    statement_chunk_pool:
        std::sync::Arc<tidb_goruntime::sync::Mutex<Option<tidb_executor::stmt_ctx_build::StatementChunkPool>>>,
    /// The chunk an executor took from `chunk_alloc` for the connection to
    /// write the statement's result through (Go `ExplainExec`'s record set).
    result_write_chunk: std::sync::Arc<tidb_hack::go_plain::GoPlain<Option<tidb_chunk::chunk::Chunk>>>,
    /// Go `session.commitWaitGroup` (`GetCommitWaitGroup`) plus pre-built
    /// transaction lifecycle and `last_txn_info` hooks reused across statements.
    commit_wait_group: SessionCommitWaitState,
    /// Whether a connection writes this session's results (Go `clientConn`'s
    /// `writeChunks`); an in-process caller reads them unpooled, as Go's
    /// testkit `rs.NewChunk(nil)` does.
    pub(crate) connection_writes_results: bool,
    /// Whether the last statement failed, so its allocator is recreated
    /// (Go `ClearAlloc(&alloc, hasErr)`).
    chunk_alloc_failed: bool,
    /// Go `TraceExec.executeChild` calls ExecuteStmt inside the same client
    /// command; only clientConn.dispatch resets its allocator.
    nested_chunk_alloc: bool,
    /// Go `SessionVars.MemDBFootprint`: the transaction buffer's size,
    /// counted under the session tracker that `tidb_mem_quota_query` limits.
    mem_db_footprint: Arc<tidb_hack::go_plain::GoPlain<Option<Arc<tidb_memory::Tracker>>>>,
    global_config_syncer: Option<Arc<tidb_domain_globalconfigsync::GlobalConfigSyncer>>,
    catalog: SharedCatalog,
    /// The system session an account statement's executor runs its
    /// `mysql.*` SQL on while the statement runs (Go `GetSysSession`).
    account_sql: Option<crate::user_table::AccountSql>,
    /// The statement its node compiled ahead of the executor that runs it
    /// ([`Session::compile_statement`]), which that executor's own compile
    /// takes instead of building and checking the plan again.
    precompiled: Option<crate::identity::PrecompiledStatement>,
    /// Go `preprocessor.inPrepare`: prepared DDL retains its prepared resolve context.
    in_prepare: bool,
    /// Go `Simple.IsFromRemote` / `SQLBindPlan.IsFromRemote`: the statement
    /// running is a peer's broadcast (`pbToBroadcastQuery`), which runs on
    /// this instance and is never broadcast again.
    pub(crate) from_remote: bool,
    /// What the session's executors reach through Go's `Domain`; `None` for
    /// an in-process session.
    domain_services: Option<crate::domain_services::DomainServices>,
    /// Go `Domain.NotifyUpdateAllUsersPrivilege`: the domain's reload of
    /// every user and its announcement to every node of the cluster after
    /// FLUSH PRIVILEGES. `None` for a session with no domain, which reloads
    /// its own registry.
    privilege_change_notifier: Option<Arc<dyn Fn() -> Result<(), DriverError> + Send + Sync>>,
    /// The users an account executor named to Go's `NotifyUpdatePrivilege`
    /// while its system session's transaction is open; notified once it
    /// commits.
    pending_privilege_users: Option<Vec<String>>,
    /// Go `session.values`: heterogeneous values addressed by session-context
    /// stringer keys. Values must be thread-safe because the native session
    /// moves between connection workers.
    context_values: HashMap<String, Box<dyn std::any::Any + Send + Sync>>,
    /// Shared with every executor context built for the current attempt.
    executor_first_run_breakpoint: Arc<std::sync::atomic::AtomicBool>,
    /// Whether the statement's executor has started and answers no columns:
    /// Go runs it in `ExecStmt.handleNoDelay`, so its failure ends a
    /// pessimistic transaction with deferred uniqueness checks
    /// (`handlePessimisticDML`). A statement `Compile` refused never sets it.
    pub(crate) in_no_delay_executor: bool,
    /// Go `StmtCtx.RunawayChecker` of the running statement, replaced when
    /// each statement starts.
    statement_runaway: Arc<tidb_sessionctx::StatementRunaway>,
    /// The cluster transaction layer owns the attempt boundary while this is
    /// true, so inner pessimistic retries do not re-arm the first-run hook.
    external_executor_breakpoint_scope: bool,
    /// One connection-wide memory/disk tracker pair. Every statement gets a
    /// fresh child below these roots, so an open cursor remains counted when
    /// the client starts its next command.
    session_memory: tidb_executor::SessionMemory,
    /// The current statement's actual result-retention authority.
    ///
    /// Go retains `SessionVars.StmtCtx` until the next statement reset and a
    /// cursor keeps that context's tracker. Rust used to construct a second
    /// statement tracker after execution; this slot lets the result keep the
    /// same tracker the executor used.
    statement_result_authority: std::cell::RefCell<Option<ResultMaterializationAuthority>>,
    /// Go `digestKey := normalizedSQL` (`session.go`, the arbitrator
    /// registration): the current statement's normalized text, which keys
    /// the memory arbitrator's digest profile so a repeat of the same
    /// statement reserves its previous peak up front. It uses ordinary
    /// normalization of the original SQL, including for cached point reads;
    /// no AST restoration or binding-specific database qualification is needed.
    /// It is computed only while the arbitrator is enabled.
    current_sql_digest_key: String,
    /// The running statement's normalized text, computed once at statement
    /// start with its digest (Go `StatementContext.SQLDigest`) and consumed by the
    /// memory arbitration key; `None` when arbitration is off.
    statement_normalized_sql: Option<String>,
    statement_observation: Option<tidb_executor::exec_stmt_observation::StatementObservation>,
    /// Whether the running statement's record set was detached for a lazy
    /// cursor (Go `execStmtResult.TryDetach`): only its `finishStmt` runs,
    /// never the abandoned record set's `FinishExecuteStmt`.
    pub(crate) statement_detached: bool,
    /// Go `StmtCtx.IsStaleness`, cleared by FinishExecuteStmt.
    statement_is_staleness: bool,
    /// The statement runs in the stale transaction opened for it alone; its
    /// read-only checks came before that transaction, as Go's do.
    running_as_of: bool,
    /// Go `sessiontxn.AssertLockErr` failpoint assertion data.
    assert_lock_errors: Option<std::collections::BTreeMap<String, usize>>,
    /// Go `sctx.Value(sessiontxn.AssertRecordsKey)`.
    assert_records: Option<std::collections::BTreeSet<String>>,
    /// Go `sctx.Value(sessiontxn.AssertTxnInfoSchemaKey)`: the expected
    /// schema version.
    assert_txn_info_schema: Option<i64>,
    /// Go `sctx.Value(sessiontxn.AssertTxnInfoSchemaAfterRetryKey)`.
    assert_txn_info_schema_after_retry: Option<i64>,
    /// Go `pkg/sessiontxn/failpoint.go`'s counters (`sctx.Value`).
    tso_counters: std::sync::Arc<tidb_sessiontxn::failpoint::TsoCounters>,
    pending_observation_parse: Option<(String, Duration)>,
    pending_statement_exec_details: Option<observation::PendingStatementExecDetails>,
    /// The `util.ExecDetailsKey` and `util.RUDetailsCtxKey` values of the
    /// ctx a caller hands `ExecuteStmt`, for the next statement.
    ctx_exec_details: Option<user_table::StatementCtxDetails>,
    /// Go `SessionVars.PrevTraceID` and the running statement's own.
    stmt_trace_ids: session_traceevent::StmtTraceIds,
    /// Go `TxnCtx.StatementCount`.
    txn_statement_count: std::cell::Cell<u64>,
    routed_statement_observation_depth: u32,
    /// The outer routed statement's kind, for Go `ResetContextOfStmt`'s
    /// `ROW_COUNT()` promotion that a routed statement does not reach
    /// through the executor's own boundary.
    routed_statement_kind: Option<crate::classify::StatementKind>,
    /// The `PlanCacheStmt.UncacheableReason` of the prepared statement a
    /// routed EXECUTE runs, while it runs.
    routed_uncacheable_reason: Option<String>,
    previous_summary_statement: Option<Arc<tidb_executor::exec_stmt_observation::StatementLogText>>,
    statement_stats: Arc<tidb_topsql_stmtstats::StatementStats>,
    /// Go's statement ctx values (`RUDetails`, resource-group taggers) of the
    /// statement that runs, shared with its transactions and requests.
    statement_kv_context: tidb_kv::StatementKvContextCell,
    /// Go `SessionVars.TxnCtx` of the open transaction; `Some` is `InTxn`.
    txn_ctx: Option<txn::TxnCtx>,
    /// Go `LazyTxn.writeSLI`: transaction write-throughput state shared by
    /// every statement until the transaction ends.
    write_sli: tidb_sli::TxnWriteThroughputSli,
    /// Go `SessionVars.LocalTemporaryTables` (an `infoschema.SessionTables`):
    /// the LOCAL temporary tables this connection created, as
    /// `(folded schema, folded name, table)`.
    ///
    /// They live HERE and not in the shared catalog because that is the whole
    /// meaning of the kind: no DDL job creates one, no other session can name
    /// one, and none of them outlives the connection. The catalog sees them
    /// only for the duration of one statement --
    /// [`Session::with_catalog_mut`] attaches them and takes them back, which
    /// is Go's `AttachLocalTemporaryTableInfoSchema` /
    /// `DetachLocalTemporaryTableInfoSchema` pair around each statement.
    ///
    /// Go DETACHES the overlay again in three narrower places: `SHOW CREATE
    /// VIEW` / `SHOW CREATE SEQUENCE` (`preprocess.go:551`), the by-name
    /// `SHOW TABLES` (which `SessionExtendedInfoSchema::table_names` excludes), and while
    /// expanding a view's body (`logical_plan_builder.go:4941`), which the
    /// planner reads through the catalog's detached view.
    local_temporary_tables: tidb_infoschema::session_tables::SessionTables,
    /// Go `SessionVars.TemporaryTableData`: the committed rows of the LOCAL
    /// temporary tables, created with the first one.
    temporary_table_data: Option<tidb_variable::temporary_table_data::SessionData>,
    /// Go `TxnCtx.TemporaryTables`: built fresh for each transaction
    /// ([`Session::reset_transaction_scope`]).
    txn_temporary_tables: tidb_tblctx::temporary_table::TemporaryTables,
    /// Go `TxnCtx.CachedTables`: the cached tables this transaction wrote,
    /// whose write locks its commit takes.
    txn_cached_tables: tidb_tblctx::temporary_table::CachedTables,
    /// The transaction store and the published temporary tables (see
    /// [`temptable::SessionTemporaryTables`]).
    temporary: temptable::SessionTemporaryTables,
    /// Go `sctx.GetInfoSchema()`: the node's schema this session's catalog
    /// was built from, which `DDLExec` builds a LOCAL temporary table's
    /// `TableInfo` against. `None` for a session no node opened.
    info_schema: Option<Arc<tidb_infoschema::SessionExtendedInfoSchema>>,
    /// Go `SessionVars.HypoIndexes`: session state, never schema.
    hypo_indexes: Arc<tidb_variable::hypo_index::HypoIndexes>,
    /// Go `SessionVars.HypoTiFlashReplicas`: session state, never schema.
    hypo_tiflash_replicas: Arc<tidb_variable::hypo_index::HypoTiFlashReplicas>,
    /// The session's system and user variables.
    vars: SessionVars,
    /// Go `StmtCtx.StmtHints`: the canonical statement-hint parse result for
    /// the statement currently executing. It is reset at every statement
    /// boundary and replaced after `hint.ParseStmtHints`.
    stmt_hints: tidb_hint::StmtHints,
    /// Go `ExecStmt` of the running INSERT / UPDATE / DELETE, kept after its
    /// execution for a pessimistic retry ([`Session::take_retry_exec_stmt`]).
    exec_stmt: Option<Box<crate::dispatch::ExecStmt>>,
    /// The running statement is being retried after a pessimistic lock
    /// conflict (Go `handlePessimisticLockError`), not replayed by
    /// `session.retry`: its compiled plan executes again.
    pessimistic_retry: bool,
    /// Go `StmtCtx.ResourceGroupName`: the group selected for the statement
    /// currently passing through the session funnel. It starts from
    /// [`Self::resource_group`] at every statement boundary and may be
    /// replaced by that statement's last `RESOURCE_GROUP` hint.
    active_resource_group: String,
    /// Go: the statement's accepted `RESOURCE_GROUP` hint (`optimize.go`)
    /// or the rebind of a dropped session group
    /// (`rebindDroppedResourceGroup`), the statement events that move an
    /// open transaction's requests to the statement's group
    /// (`kv.SetTxnResourceGroup`). Otherwise a transaction keeps the group
    /// it was activated with.
    statement_retargets_txn_resource_group: bool,
    /// The warnings the last statement produced, which Go keeps in
    /// `StmtCtx.warnings` and `SHOW WARNINGS` reads.
    warnings: Vec<SqlWarn>,
    /// Go `handleQuery`'s `parserWarns` of the running multi-statement text.
    multi_statements: warnings::MultiStatements,
    /// Why Go's prepared plan cache refused the running EXECUTE (`hint_only`
    /// without `use_plan_cache()`, or an `ignore_plan_cache()` hint),
    /// reported after the uncached statement's boundary.
    pending_plan_cache_refusal: Option<&'static str>,
    /// The statement's plan is a cached one, whose hints were parsed when it
    /// was built (Go `PlanCacheValue.StmtHints`).
    hints_from_cached_plan: bool,
    /// Go `StatementContext.InShowWarning`: set for exactly the statements
    /// that inherit the buffer, and the reason `WarningCount()` reports 0 for
    /// them. See [`Session::wire_warning_count`].
    in_show_warning: bool,
    /// Go `SessionVars.ActiveRoles`: the roles this session has activated,
    /// which every privilege check widens through and which `CURRENT_ROLE()`
    /// reports. A fresh session starts with its account's DEFAULT roles
    /// (Go activates them in `Auth`); `SET ROLE` replaces the set wholesale.
    /// This connection's lock references over the domain/server lock service.
    advisory_locks: tidb_sessionctx::advisory_lock_state::AdvisoryLockSession,
    /// Go `session.lockedTables`: the tables this session holds a
    /// `LOCK TABLES` lock on, by table ID ([`crate::table_lock`]).
    locked_tables: tidb_sessionctx::SessionTableLocks,
    selected_lock_keys: Option<tidb_sessionctx::select_lock::SelectedLockKeys>,
    /// Go `TxnCtx.IsPessimistic` for an autocommit statement whose implicit
    /// transaction `decideTxnMode` made pessimistic, set by the storage owner
    /// for the statement attempt it runs.
    autocommit_pessimistic_statement: bool,
    /// Go's `StatementContext.LastMessage`, retained until the next statement
    /// so the MySQL OK/EOF writer can publish UPDATE's summary text.
    statement_message: String,
    /// Go `StatementContext.AffectedRows()` for a statement that answers rows -- the
    /// write under `EXPLAIN ANALYZE` -- which the result set's terminal OK
    /// packet carries. A write's own OK packet takes its count directly.
    statement_affected_rows: u64,
    /// Go `ctx.Value(LoadDataReaderBuilderKey)`: what a `LOAD DATA LOCAL`
    /// reads the client's file through.
    load_data_reader_builder: Option<std::sync::Weak<dyn tidb_executor::load_data::LoadDataReaderBuilder>>,
    /// Go `ctx.Value(PlanReplayerDumpVarKey)`: a `PLAN REPLAYER DUMP` of a
    /// client file, waiting for the connection to read it.
    plan_replayer_dump_info: Option<tidb_executor::plan_replayer::PlanReplayerDumpInfo>,
    /// Go `ctx.Value(PlanReplayerLoadVarKey)`: a `PLAN REPLAYER LOAD`'s file
    /// path, waiting for the connection to read it.
    plan_replayer_load_info: Option<String>,
    /// Whether the connection accepted this statement's client-file request:
    /// Go refuses a LOCAL load without the capability BEFORE the statement
    /// context resets.
    local_infile_accepted: bool,
    /// Go `StatementContext.AddSetVarHintRestore`: the session overrides a `SET_VAR`
    /// hint overwrote for the duration of ONE statement, put back when that
    /// statement finishes whether it succeeded or failed.
    set_var_hint_restore: Vec<(String, Option<String>)>,
    /// The class of the statement currently running, which decides what
    /// `ROW_COUNT()` reports next (Go's `StmtCtx.InSelectStmt` /
    /// `InInsertStmt` / `InUpdateStmt` / `InDeleteStmt` bits, read by
    /// `ResetContextOfStmt`). It is recorded even for a statement that ends
    /// in an error, because Go's bits survive the failure too.
    statement_kind: StatementKind,
    /// Go `StmtCtx.IsReadOnly` (`core.IsReadOnly`), set beside
    /// [`Self::statement_kind`] by `ResetContextOfStmt`.
    statement_read_only: bool,
    /// Go `StmtCtx.InSelectStmt` for the running statement, which
    /// `GetMaxKeysRead` reads: a SELECT or set operation, EXPLAIN unwrapped.
    statement_in_select: bool,
    /// The running statement's processed keys, shared by every context it
    /// builds (Go `DistSQLContext.MaxKeysReadCounter`).
    statement_keys_read: Arc<std::sync::atomic::AtomicU64>,
    /// Go `SessionVars.TxnCtx.forUpdateTS` as the cluster tier last published
    /// it for a pessimistic statement. A value older than the open
    /// transaction's start is stale and `GetForUpdateTS` answers the start.
    current_for_update_ts: tidb_exprctx::CurrentTso,
    /// The running statement's own `TxnCtx.StartTS` when its tier tore the
    /// autocommit transaction down (clearing [`Self::current_tso`]) before
    /// the statement finished; zero otherwise.
    statement_txn_start_ts: u64,
    /// The start timestamp of the transaction the running statement began
    /// inside and itself ended (`COMMIT`, `ROLLBACK`, an implicit commit):
    /// Go's `origTxnCtx`, which outlives the transaction.
    statement_ended_txn_start_ts: Option<u64>,
    /// Whether the running statement is a `BEGIN`, whose transaction gets a
    /// `TxnCtx` of its own rather than the statement's (`origTxnCtx`).
    statement_began_txn: bool,
    /// Whether the running statement already ran Go's `CommitTxn`
    /// ([`Self::set_txn_isolation_level_one_shot_state_for_next_txn`]).
    statement_committed_txn: bool,
    /// Go `ConnectionInfo.Attributes`: the handshake's connection attributes.
    connection_attributes: std::collections::BTreeMap<String, String>,
    /// Go `txn.GetMemBuffer()`: the current transaction's (or, in autocommit,
    /// the current statement's) staged-write tracker. See
    /// [`tidb_kv::staged_writes::StagedWrites`].
    ///
    /// Reset by replacing the whole handle with a fresh, empty one at every
    /// transaction/statement boundary that starts clean (`open_txn_ctx`
    /// for `BEGIN`/lazy activation; the `!in_transaction()` branch in
    /// dispatch for a plain autocommit statement) -- never by walking and
    /// clearing table-by-table, since nothing else ever holds a reference to
    /// the handle being replaced. A statement that CONTINUES an open
    /// transaction is the one case that must NOT reset it: read-your-own-
    /// writes has to see every earlier statement's staged rows until COMMIT
    /// or ROLLBACK ends the transaction.
    staged_writes: std::sync::Arc<tidb_kv::staged_writes::StagedWrites>,
    /// The node's server-info syncer, when the deployment has one.
    ///
    /// Go reads `information_schema.TIDB_SERVERS_INFO` through
    /// `infosync.GetAllServerInfo`, which answers the whole cluster when an
    /// etcd client is present and THIS node alone when it is not. `None`
    /// here is the tier that has no node identity at all -- an embedded
    /// session -- and reads back as an empty table.
    server_info_syncer: Option<std::sync::Arc<tidb_domain_serverinfo::serverinfo_syncer::Syncer>>,
    cluster_topology: Option<Arc<tidb_domain::cluster_topology::ClusterTopology>>,
    cluster_config: Option<Arc<tidb_executor::cluster_config::ClusterConfigClient>>,
    /// Go `executor.TestSetConfigServerInfoKey`'s session value.
    test_set_config_server_info: Option<TestSetConfigServerInfo>,
    /// Go `executor.TestSetConfigHTTPHandlerKey`'s session value.
    test_set_config_http_handler: Option<TestSetConfigHttpHandler>,
    cluster_diagnostics: Option<Arc<tidb_executor::cluster_diagnostics::ClusterDiagnosticsClient>>,
    cluster_peer: Option<Arc<tidb_executor::cluster_peer::ClusterPeerClient>>,
    /// The domain identity getter shared with server-info publication.
    server_id_getter: Arc<dyn Fn() -> u64 + Send + Sync>,
    /// The cluster schema version this node follows, which `ADMIN SHOW DDL`
    /// reports. Absent on the in-process tier, whose catalog is not a
    /// cluster's.
    cluster_schema_version: Option<std::sync::Arc<dyn Fn() -> i64 + Send + Sync>>,
    /// Go `GetLatestISWithoutSessExt` and `table.TableFromMeta`, which
    /// `tryLockMDLAndUpdateSchemaIfNecessary` reads a changed table from.
    /// Absent on a tier whose catalog is not a cluster's.
    latest_info_schema: Option<std::sync::Arc<dyn LatestInfoSchema>>,
    /// Go `executor.TakeSnapshot`, which the workload repository installs.
    take_snapshot: Option<tidb_executor::admin::TakeSnapshot>,
    /// Go Domain's node-global index-usage collector, read by
    /// `information_schema.TIDB_INDEX_USAGE`.
    index_usage_collector: Arc<tidb_stats_handle_usage_indexusage::Collector>,
    /// Go session `idxUsageCollector`, present only while Domain statistics
    /// updating and execution-info collection are both enabled.
    session_index_usage_collector:
        Option<Arc<Mutex<tidb_stats_handle_usage_indexusage::SessionIndexUsageCollector>>>,
    /// The node's storage-backed current lock-wait reader.
    data_lock_waits: Option<std::sync::Arc<dyn DataLockWaitsProvider>>,
    tiflash_client: Option<std::sync::Arc<dyn tidb_kv::tiflash_client::TiFlashClient>>,
    historical_read_provider: Option<Arc<txn::HistoricalReadProvider>>,
    /// The server's activation of the statement's transaction; see
    /// [`Self::set_statement_txn_activator`].
    statement_txn_activator: Option<Arc<txn::StatementTxnActivator>>,
    snapshot_schema_provider: Option<Arc<txn::SnapshotSchemaProvider>>,
    /// Go `sctx.GetStore().GetMinSafeTS(txnScope)`.
    min_safe_ts_provider: Option<Arc<txn::MinSafeTsProvider>>,
    /// Go `GetOracle().GetStaleTimestamp`, the provider `AS OF` installs.
    stale_timestamp_provider: Option<Arc<txn::StaleTimestampProvider>>,
    /// Go `StmtCtx.StaleTSOProvider`'s value for the running statement, in
    /// seconds: `NOW()` reads it (`getStmtTimestamp`).
    pub(crate) stale_tso_now: Option<f64>,
    /// How many top-level compiles (Go `executor.Compile`) have succeeded:
    /// a prepared EXECUTE, which may compile once per attempt, counts its
    /// statement once if any attempt planned it.
    successful_compiles: u64,
    snapshot_schema: Option<(u64, SessionExtendedInfoSchema)>,
    /// Statement-only SnapshotTS override; the ordinary transaction stays intact.
    statement_snapshot: Option<(u64, txn::HistoricalRead)>,
    /// Go `GetRestrictedSQLExecutor`: internal sessions of the node, absent
    /// on the in-process tier; see [`restricted_sql`].
    restricted_sql_executor: tidb_executor::memtable_reader::RestrictedSql,
    /// This session as the issuer of its restricted statements.
    restricted_sql_issuer: std::sync::Arc<restricted_sql::RestrictedSqlIssuer>,
    /// Go `SessionVars.InspectionTableCache`.
    inspection_table_cache: std::sync::Arc<tidb_executor::memtable_reader::InspectionTableCache>,
    /// Go `pointPlans`: the point plan a multi-statement query's prefetch
    /// built for each of its statements, empty when it built none.
    pub(crate) prefetched_point_plans: Vec<std::sync::Arc<dyn std::any::Any + Send + Sync>>,
    /// Go `cc.ctx.Value(plannercore.PointPlanKey)` for the running statement.
    pub(crate) point_plan_val: Option<std::sync::Arc<dyn std::any::Any + Send + Sync>>,
    /// The statistics handle's persisted predicate-column usage reader.
    column_stats_usage: Option<std::sync::Arc<dyn ColumnStatsUsageProvider>>,
    /// The persisted analyze-job reader shared by SHOW and ANALYZE_STATUS.
    analyze_status: Option<std::sync::Arc<dyn AnalyzeStatusProvider>>,
    /// Go `pdhelper.GlobalPDHelper`: the node's, installed when the session
    /// opens; a session with no node behind it has a store without PD.
    approximate_table_counts:
        std::sync::Arc<dyn tidb_pdhelper::ApproximateTableCountProvider>,
    /// Pinned Go's fresh information-schema table-size reader.
    table_storage_stats: Option<std::sync::Arc<dyn TableStorageStatsProvider>>,
    /// Where the BDR role lives when it is not this catalog's (a cluster
    /// node's TiKV meta).
    bdr_role_store: Option<std::sync::Arc<dyn BdrRoleStore>>,
    /// The session's store's meta global-id allocator, installed by the node
    /// that opened the session (Go's `sctx.GetStore()`).
    global_ids: Option<std::sync::Arc<dyn GlobalIdGenerator>>,
    /// The session's store's regions (Go `sctx.GetStore()` as
    /// `kv.SplittableStore` and the region cache), installed by the node; a
    /// session with no store behind it keeps one in-process region map.
    regions: std::sync::Arc<dyn tidb_kv::region_map::RegionStore>,
    /// Where `ADMIN SHOW DDL JOBS` and `information_schema.DDL_JOBS` read
    /// the cluster's DDL jobs; the catalog's own history without one.
    ddl_job_history_store: Option<std::sync::Arc<dyn DdlJobHistoryStore>>,
    /// The DDL owner manager and the related-table set every statement's
    /// context reaches, with the context's callbacks over them built once
    /// ([`StatementHandles`]).
    statement_handles: StatementHandles,
    /// Go's session-local `SessionStatsItem`, swept into the statistics
    /// handle independently of statement execution.
    stats_collector: Option<std::sync::Arc<tidb_stats_handle_usage::SessionStatsItem>>,
    /// Go `SessionVars.TxnCtx.TableDeltaMap`, published only after commit,
    /// and `InsertTTLRowsCount`.
    txn_writes: std::sync::Arc<tidb_variable::table_delta::TxnWrites>,
    /// Parsed-products cache over the raw system-variable text, keyed by
    /// [`vars::SessionVars::generation`]. Go holds these as typed fields on
    /// `SessionVars`, updated by each variable's `SetSession` hook, so a
    /// statement never re-parses `sql_mode` or re-reads thirty cost knobs
    /// through string lookups; the generation stamp buys the same read cost
    /// without a hook per variable. Measured before the cache: the two were
    /// the hottest user-code frames under sysbench, ahead of the parser.
    statement_var_cache:
        std::cell::RefCell<Option<std::sync::Arc<tidb_executor::stmt_ctx_build::StatementVarSnapshot>>>,
    cost_env_cache:
        std::cell::RefCell<Option<(u64, Arc<tidb_planner::find_best_task::coster::CostEnv>)>>,
    prepared_plan_cache_environment_cache:
        std::cell::RefCell<Option<tidb_executor::compiler::prepared_ast::PreparedPlanCacheEnvironmentCache>>,
    /// Where this session reports the tables its statements bind, for the
    /// node's metadata-lock gate; see [`MdlRelatedTableSink`].
    mdl_related_tables: Option<std::sync::Arc<dyn MdlRelatedTableSink>>,
    /// Whether the running statement locks the tables it binds (Go's
    /// `IsAutoCommitTxn && StmtCtx.IsReadOnly` exemption does not apply), so
    /// the planner records them on [`Self::mdl_related_tables`], and how an
    /// internal session skips some of them (fd418040e3b).
    mdl_statement_locks: MdlStatementLocks,
    /// Whether this statement's tables went through the metadata-lock
    /// recording already, by a cached EXECUTE in a transaction (Go
    /// `GetPlanFromPlanCache` step 3): the compile funnel then records them
    /// no second time, as Go's cached execution records them once.
    mdl_tables_recorded_by_plan_cache: bool,
    /// The tables the running statement has already locked: Go's
    /// `GetRelatedTableForMDL().Load(id)` check, so each is recorded once.
    /// Inserted into by every statement: foldhash, not SipHash.
    mdl_statement_tables: std::sync::Arc<tidb_hack::go_plain::GoPlain<std::collections::HashSet<i64, foldhash::fast::RandomState>>>,
    /// Go `ExecuteStmt(ctx, ...)`'s `ctx`: the running statement's context,
    /// which a materialized view task's context derives from (Go
    /// `newMVTaskCancelController(kctx)`); a connection's statements run
    /// under the background context.
    pub(crate) exec_ctx: tidb_gocontext::Context,
    /// Go `MViewCompleteDeltaApply.RefreshReadTSO` / `RefreshSources`: what
    /// the refresh session's last COMPLETE DELTA APPLY statement confirmed
    /// (`buildMViewCompleteDeltaApply`), which the refresh reads back.
    pub(crate) refresh_plan_input: Option<(u64, Vec<tidb_model::MViewRefreshSource>)>,
    /// Go `StmtCtx.LastInsertID`/`LastInsertIDSet`: the id the RUNNING
    /// statement publishes. The session owns the cell and lends it to every
    /// [`tidb_sessionctx::StmtContext`] the statement builds, so an allocating
    /// INSERT and `LAST_INSERT_ID(expr)` write one place, not two.
    published_last_insert_id: Arc<tidb_hack::go_plain::GoPlain<Option<u64>>>,
    /// Go `SessionVars.RetryInfo`: whether a statement is being run again and
    /// the ids its attempts gave their rows. The retry loop is above the
    /// statement: each attempt builds its own `StmtContext`, and this crosses
    /// between them.
    retry_info: Arc<tidb_hack::go_plain::GoPlain<tidb_sessionctx::RetryInfo>>,
    /// The running statement is being re-executed (Go
    /// `handlePessimisticLockError`, `session.retry`): its next entry is
    /// `StmtCtx.ResetForRetry`, not `ResetContextOfStmt`.
    retrying_statement: bool,
    /// Go `StmtCtx.RCCheckTS`, decided at statement start
    /// (`PessimisticRCTxnContextProvider.OnStmtStart`).
    stmt_rc_check_ts: bool,
    /// The session transaction provider's `AdviseOptimizeWithPlan` advisor,
    /// published at statement start (`OnStmtStart`).
    stmt_txn_plan_advisor: Option<std::sync::Arc<dyn tidb_sessionctx::TxnPlanAdvisor>>,
    /// The statement's provider has had its `OnStmtStart` (Go calls it once,
    /// in `ExecuteStmt`, before `Compile`).
    stmt_provider_started: bool,
    /// The running statement's transaction, lent by its lifecycle when the
    /// statement may commit in batches (see [`batch_dml`]).
    lent_txn: Option<Box<batch_dml::LentTxn>>,
    /// Go `SessionVars.LastCommitTS` as the transaction openers read it at
    /// activation (`ActivateTxn`'s start-ts check).
    last_commit_ts_cell: std::sync::Arc<std::sync::atomic::AtomicU64>,
    /// Go `StmtCtx.WeakConsistency`, decided at statement start
    /// (`ResetContextOfStmt`'s `isWeakConsistencyRead`).
    stmt_weak_consistency: bool,
    /// Go `SessionVars.RowIDShardGenerator`: retains one random shard for
    /// `@@tidb_shard_allocate_step` generated IDs across statement contexts.
    row_id_shards: Arc<tidb_hack::go_plain::GoPlain<tidb_sessionctx::RowIdShardGenerator>>,
    /// Go's separate non-prepared statement metadata LRU.
    non_prepared_plan_cache: non_prepared_plan_cache::NonPreparedPlanCache,
    plan_cache_rebuild: tidb_executor::SessionPlanCache,
    plan_cache_invalidation: Arc<tidb_executor::PlanCacheInvalidation>,
    /// Go `sessionctx.Context.GetStatsHandle()`.
    stats_handle: Arc<tidb_stats_handle::StatsHandle>,
    /// The parser warnings of the statement now running, with where they
    /// start in [`Self::warnings`]; see
    /// [`Self::move_parse_warnings_behind_execution`].
    pub(crate) parse_warnings: Option<(usize, Vec<SqlWarn>)>,
    /// Go `parserWarns`: the current command's parser warnings, which the
    /// connection hands every re-run of the statement.
    pub(crate) statement_parse_warnings: Vec<SqlWarn>,
    /// Go `clientConn.handleQuery`'s TiFlash fallback: TiFlash is out of
    /// `IsolationReadEngines` for the statement's re-run.
    pub(crate) tiflash_fallback: bool,
    /// Go `ExecStmt.OutputNames` of the statement's materialized query
    /// result, one per column; empty for any other result. With
    /// `last_result_current_db` they give Go `recordSet.Fields()`, which the
    /// wire's column definitions and text rows read.
    pub(crate) last_result_output_names: tidb_datatype::OutputNames,
    /// Go `SessionVars.CurrentDB` when that result's statement opened.
    pub(crate) last_result_current_db: String,
    /// Go `SessionVars.userVars`: this session's user variables, keyed
    /// lowercased, with independent runtime values and declared SQL types.
    /// Planning may publish a type before any value exists.
    ///
    /// The session owns the store and lends the handle to every statement
    /// context, because `@x := expr` writes it from INSIDE expression
    /// evaluation -- once per row, visible to the next select-list item.
    user_vars: tidb_variable::user_vars::UserVars,
    /// Go `PlanCtxExtended.readonlyUserVars`: the user variables `Preprocess`
    /// found the current statement only reads.
    readonly_user_vars: Arc<std::collections::HashSet<String>>,
    /// Go `SessionVars.SequenceState`: the last value THIS SESSION took from
    /// each sequence, keyed by lowercase `db.name`, which is what `LASTVAL`
    /// reports. It is SESSION state, not the sequence's stored counter -- a
    /// fresh session reads `NULL` from a sequence other sessions have advanced
    /// (captured: `lastval` before any `nextval` is `<nil>`).
    sequence_last_values: Arc<tidb_goruntime::sync::Mutex<HashMap<i64, i64>>>,
    /// Whether the front end's parse already opened THIS statement's warning
    /// boundary (go `ResetContextOfStmt` runs once per statement): a second
    /// boundary for the same statement would reset the counts the first one
    /// snapshotted.
    statement_boundary_open: bool,
    /// Whether a binary EXECUTE already ran THIS statement's
    /// `ResetContextOfStmt` before it looked its plan up in the cache
    /// ([`Self::reset_context_of_prepared_stmt`]); the execution that follows
    /// runs under that context.
    context_of_stmt_reset: bool,
    /// Privilege requests derived once per prepared text -- Go's
    /// `PlanCacheStmt.VisitInfos`, checked on every EXECUTE without
    /// re-walking the statement.
    /// This connection's registration in the server's process list, which the
    /// front end installs. `None` for a session with no server front; such a
    /// session still answers `SHOW PROCESSLIST` -- with the single row it can
    /// honestly report, itself.
    process: Option<process::ProcessGuard>,
    /// Whether this session holds the `PROCESS` privilege, which decides
    /// what `SHOW PROCESSLIST` and `information_schema.PROCESSLIST` let it
    /// see (Go `hasPriv(ctx, mysql.ProcessPriv)`).
    ///
    /// This is a direct test/front-end override. Normal SQL authorization
    /// reads the shared [`tidb_privilege::PrivilegeRegistry`] below, whose
    /// `GRANT PROCESS ON *.*` path is shared by every session.
    has_process_priv: bool,
    /// The server's account/global-privilege registry, shared by every
    /// session a front end opens (see [`tidb_privilege::PrivilegeRegistry`]).
    /// `None` for a session with no front end (unit tests, internal use),
    /// which is why every check through it falls back to the pre-existing
    /// bit above rather than treating an absent registry as "no privilege".
    privileges: Option<tidb_privilege::PrivilegeRegistry>,
    /// Go `UserPrivileges`' extension access checks and auth-plugin
    /// verification, the read-only bypass, and the statement privilege
    /// checks built over them ([`identity::PrivilegeExtras`]).
    privilege_extras: identity::PrivilegeExtras,
    session_extensions: tidb_extension::SessionExtensions,
    extension_statement: Option<extension::StatementFacts>,
    /// Go's process-wide `privileges.SkipWithGrant` admission copied onto
    /// this connection by the front end. The registry remains attached for
    /// account/role storage, while authorization readers treat the session
    /// as unrestricted.
    privilege_bypassed: bool,
    /// Go `InfoSyncer().GetSessionManager()` for a session with no process
    /// entry of its own (internal work): the node's process registry, which
    /// `TIDB_TRX` reads in its place.
    pub(crate) domain_process_registry: Option<tidb_sessmgr::ProcessRegistry>,
    /// Go `SessionVars.Rng`: the generator unseeded `RAND()` advances, shared
    /// across every statement of this session (unlike constant `RAND(N)`,
    /// which owns a fresh per-statement generator -- see `StmtContext`).
    /// Go `SessionVars.PreparedStmtNameToID` / `PreparedStmts`: the SQL-level
    /// prepared statements this session holds. Per-session and not shared: a
    /// peer over the same catalog holds its own.
    prepared_statements: prepared_statements::PreparedStore,
    protocol_session_states: session_states::ProtocolSessionStates,
    /// Go PlanCacheParams, shared by contexts belonging to the current execution.
    prepared_params: Option<Arc<[Datum]>>,
    /// Go's `sessionBindingHandle` (`pkg/bindinfo/session_handle.go`): the
    /// SQL bindings created with `CREATE [SESSION] BINDING`. Session-scoped
    /// and unshared. Cluster GLOBAL bindings use the node cache below.
    session_bindings: binding::SessionBindings,
    /// Where Go's global binding handle comes from (see
    /// [`crate::binding_arm::GlobalBindingSource`]).
    global_binding_source: crate::binding_arm::GlobalBindingSource,
    /// Independent transaction owner for cluster global-binding commands.
    global_binding_writer: Option<Arc<dyn crate::binding_arm::GlobalBindingWriter>>,
    /// Go's `DefaultExprPushDownBlacklist` and
    /// `DefaultDisabledLogicalRulesList`, published by `ADMIN RELOAD` and
    /// empty until then -- so an `INSERT` into `mysql.expr_pushdown_blacklist`
    /// alone changes no plan. SHARED across the sessions a front end opens,
    /// because Go's scope for them is one server. See [`blacklist`].
    pushdown_blacklists: blacklist::PushdownBlacklists,
    /// The client half of the protocol's local-file transfer, which
    /// `LOAD STATS` reads its dump through (see [`load_stats_arm`]).
    client_local_file_reader: Option<load_stats_arm::ClientLocalFileReader>,
    /// The channel `StmtContext::report_planned_apply` writes: whether the
    /// statement now running planned an Apply. Read by the prepared plan
    /// cache (Go's `PhysicalApply` refusal) and cleared per statement.
    planned_apply: Arc<std::sync::atomic::AtomicBool>,
    /// The [`tidb_sessionctx::StmtCtxShared`] of the statement now running
    /// (Go `vars.StmtCtx`'s mutable part).
    pub(crate) stmt_ctx_shared: Arc<tidb_sessionctx::StmtCtxShared>,
    /// Go `doCommit`'s `CommitDetailCtxKey` value for the running
    /// statement, merged into its exec details when it finishes.
    statement_commit_details: tikv_client::util::SharedCommitDetails,
    /// Go `TxnCtx.FairLockingUsed` / `TxnCtx.FairLockingEffective` of the
    /// open transaction.
    txn_fair_locking: (bool, bool),
    /// Go `ExecStmt.Ti` of the statement now running, which
    /// `updateTelemetryMetric` counts.
    telemetry_info: Arc<tidb_hack::go_plain::GoPlain<tidb_sessionctx::telemetry_info::TelemetryInfo>>,
    /// Go `session.functionUsageMu.builtinFunctionUsage`, which `Close`
    /// hands to telemetry.
    builtin_function_usage: Arc<tidb_goruntime::sync::Mutex<tidb_telemetry::BuiltinFunctionsUsage>>,
    /// Go `StmtCtx.WaitLockLeaseTime`: how long this statement's commit
    /// waited for cached tables' write locks.
    wait_lock_lease_time: std::time::Duration,
    /// Go StmtCtx.MPPQueryInfo, shared by contexts of the current statement.
    mpp_query_info: Arc<tidb_executor::MppQueryInfo>,
    /// The cluster runner may retry after the session closes an attempt.
    external_mpp_query_scope: bool,
    mpp_attempt_completed: bool,
    /// Go `ProcessInfo.BriefBinaryPlan`, populated from the ordinary physical
    /// tree before executor construction.
    process_plan_info: Arc<tidb_goruntime::sync::Mutex<tidb_stmtctx::ProcessPlanInfo>>,
    /// Go master `RefreshMaterializedViewExec.stepObserver`: the step
    /// collector of a REFRESH ... WITH PROFILE this session runs.
    pub(crate) mv_refresh_observer: Option<Arc<tidb_goruntime::sync::Mutex<tidb_executor::mview::mv_refresh_observability::MvRefreshObserveCollector>>>,
    /// Go `SessionVars.RewritePhaseInfo`, `DurationOptimizer` and
    /// `DurationWaitTS`, set by the planner and the transaction tier.
    phase_durations: tidb_variable::phase_durations::SessionPhaseDurations,
    /// Go `SessionVars.SQLCPUUsages`: the running statement's TiDB and TiKV
    /// CPU time.
    sql_cpu_usages: Arc<tidb_ppcpuusage::SqlCpuUsages>,
    /// Go `session.cursorTracker` (`cursor.NewTracker()` in `createSession`):
    /// the cursors whose record sets `execStmtResult.TryDetach` detached from
    /// this session, published on its process info for `ReportMinStartTS`.
    cursor_tracker: tidb_session_cursor::CursorTracker,
    /// Go `StmtCtx.PlanCacheUnqualified()`: why the running statement's
    /// plan cache was refused, the first reason recorded.
    statement_plan_cache_unqualified: Arc<tidb_hack::go_plain::GoPlain<String>>,
    /// Go `SessionVars.RUV2Metrics` once its statement ended: the last
    /// statement's metrics stay readable until the next one starts.
    last_ruv2_metrics: Option<Arc<tidb_execdetails::ruv2_metrics::RUV2Metrics>>,
    /// Set while a binary-protocol EXECUTE runs. Go keeps the plan detail out
    /// of the process list for that path (`executeStmtImpl`,
    /// `pkg/session/session.go`: `execStmt.Name == ""` clears `currentPlan`),
    /// so its statement contexts skip rendering `BriefBinaryPlan`.
    binary_prepared_execution: bool,
    /// The running statement is a text `EXECUTE`.
    in_execute: bool,
    /// Go `PlanCacheStmt.SnapshotTSEvaluator` of the prepared statement the
    /// running EXECUTE runs, which its preprocess hands the stale read
    /// processor (`resolveExecuteStmt`).
    /// The statement an EXECUTE runs was preprocessed at PREPARE under this
    /// schema version ([`PreprocessContext::preprocessed_at_prepare`]).
    ///
    /// [`PreprocessContext::preprocessed_at_prepare`]: tidb_planner::preprocess::PreprocessContext::preprocessed_at_prepare
    executing_preprocessed: bool,
    executing_snapshot_ts_evaluator: Option<tidb_planner::plan_cache_utils::SnapshotTsEvaluator>,
    /// Go `currentPlan` is nil for the running statement: a binary-protocol
    /// EXECUTE, whose process info keeps the last valid plan.
    current_plan_nil: bool,
    /// An autocommit `EXPLAIN ANALYZE` write waiting for its statement's
    /// commit to render (Go `IsExplainAnalyzeDML`).
    pending_explain_analyze: Option<tidb_executor::AnalyzedWrite>,
    /// The node connection a session built over a booted domain runs its
    /// statements through (Go testkit's session on `CreateMockStore`'s
    /// domain); `None` for a session that IS the node connection's own.
    pub(crate) node: Option<Box<crate::domain::cluster_session_node::NodeConn>>,
    /// Go `session.crossKS`, retained while the store half is borrowed.
    pub(crate) cross_ks: bool,
    /// Go `session.store.GetCodec().GetKeyspaceID`, immutable while NodeConn is borrowed.
    store_keyspace_id: u32,
    /// The keyspace identity of the session's domain (design §6.1), read
    /// once like `store_keyspace_id`; `None` follows the process's settings.
    keyspace: Option<Arc<tidb_keyspace::KeyspaceContext>>,
}

use tidb_sessmgr::normalize_statement_digest;
use tidb_sessmgr as process;

struct SessionCommitWaitState {
    group: std::sync::Arc<tidb_goruntime::wait_group::WaitGroup>,
    lifecycle_hooks:
        tidb_store_driver_txn::session_commit_protocol::BackgroundGoroutineLifecycleHooks,
    commit_hook: tidb_store_driver_txn::session_commit_protocol::CommitHook,
}

impl Session {
    /// Builds the Go `createSessionWithOpt` state over an already selected
    /// infoschema. Cluster bootstrap is owned by the store/domain, not by each
    /// session opened on it.
    fn unbootstrapped(
        catalog: SharedCatalog,
        node: Box<crate::domain::cluster_session_node::NodeConn>,
    ) -> Self {
        // Go's package `init`s have run before any session exists.
        tidb_planner::init();
        let plan_cache_invalidation = catalog.plan_cache_invalidation();
        let stats_handle = catalog.stats_handle();
        let mut vars = SessionVars::new();
        vars.swap_globals(Some(std::sync::Arc::new(GlobalSysvars::new())));
        let commit_wait_group = {
            let group: std::sync::Arc<tidb_goruntime::wait_group::WaitGroup> =
                std::sync::Arc::default();
            let lifecycle_hooks =
                tidb_store_driver_txn::session_commit_protocol::SessionTransactionOptions::lifecycle_hooks_for_wait_group(
                    &group,
                );
            let last_txn_info = vars.last_txn_info.clone();
            let commit_hook =
                tidb_store_driver_txn::session_commit_protocol::CommitHook(std::sync::Arc::new(
                    move |info, _| {
                        last_txn_info.set(info);
                    },
                ));
            SessionCommitWaitState {
                group,
                lifecycle_hooks,
                commit_hook,
            }
        };
        Session {
            chunk_alloc: tidb_chunk::alloc::ChunkAllocator::new(),
            use_chunk_alloc: std::sync::Arc::default(),
            statement_chunk_pool: std::sync::Arc::default(),
            chunk_pool_valid: std::sync::Arc::default(),
            result_write_chunk: std::sync::Arc::default(),
            commit_wait_group,
            connection_writes_results: false,
            chunk_alloc_failed: false,
            nested_chunk_alloc: false,
            mem_db_footprint: Arc::default(),
            catalog,
            account_sql: None,
            precompiled: None,
            in_prepare: false,
            from_remote: false,
            domain_services: None,
            privilege_change_notifier: None,
            pending_privilege_users: None,
            context_values: HashMap::new(),
            executor_first_run_breakpoint: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            in_no_delay_executor: false,
            statement_runaway: Arc::default(),
            external_executor_breakpoint_scope: false,
            session_memory: tidb_executor::SessionMemory::new(
                tidb_memory::DEF_MEM_QUOTA_QUERY,
                tidb_vardef::OomAction::Cancel,
                0,
            ),
            statement_result_authority: std::cell::RefCell::new(None),
            current_sql_digest_key: String::new(),
            statement_normalized_sql: None,
            statement_observation: None,
            statement_detached: false,
            statement_is_staleness: false,
            running_as_of: false,
            assert_lock_errors: None,
            assert_records: None,
            assert_txn_info_schema: None,
            assert_txn_info_schema_after_retry: None,
            tso_counters: std::sync::Arc::default(),
            pending_observation_parse: None,
            pending_statement_exec_details: None,
            stmt_trace_ids: Default::default(),
            txn_statement_count: Default::default(),
            ctx_exec_details: None,
            routed_statement_observation_depth: 0,
            routed_statement_kind: None,
            routed_uncacheable_reason: None,
            previous_summary_statement: None,
            statement_stats: tidb_topsql_stmtstats::create_statement_stats(),
            statement_kv_context: tidb_kv::StatementKvContextCell::default(),
            txn_ctx: None,
            write_sli: tidb_sli::TxnWriteThroughputSli::default(),
            local_temporary_tables: Vec::new(),
            temporary_table_data: None,
            txn_temporary_tables: std::sync::Arc::default(),
            txn_cached_tables: std::sync::Arc::default(),
            temporary: temptable::SessionTemporaryTables::default(),
            info_schema: None,
            hypo_indexes: Arc::default(),
            hypo_tiflash_replicas: Arc::default(),
            // Go `createSession`: `s.sessionVars.GlobalVarsAccessor = s`,
            // the node's accessor over its domain; a factory attaches its
            // shared one (`attach_globals`).
            vars,
            global_config_syncer: None,
            stmt_hints: tidb_hint::StmtHints::default(),
            exec_stmt: None,
            pessimistic_retry: false,
            active_resource_group: "default".to_owned(),
            statement_retargets_txn_resource_group: false,
            warnings: Vec::new(),
            multi_statements: warnings::MultiStatements::default(),
            pending_plan_cache_refusal: None,
            hints_from_cached_plan: false,
            in_show_warning: false,
            advisory_locks: tidb_sessionctx::advisory_lock_state::AdvisoryLockSession::default(),
            locked_tables: tidb_sessionctx::SessionTableLocks::default(),
            selected_lock_keys: None,
            autocommit_pessimistic_statement: false,
            statement_message: String::new(),
            statement_affected_rows: 0,
            load_data_reader_builder: None,
            plan_replayer_dump_info: None,
            plan_replayer_load_info: None,
            local_infile_accepted: false,
            set_var_hint_restore: Vec::new(),
            statement_kind: StatementKind::Other,
            statement_read_only: false,
            statement_in_select: false,
            statement_keys_read: Arc::default(),
            current_for_update_ts: tidb_exprctx::CurrentTso::default(),
            statement_txn_start_ts: 0,
            statement_ended_txn_start_ts: None,
            statement_began_txn: false,
            statement_committed_txn: false,
            connection_attributes: std::collections::BTreeMap::new(),
            staged_writes: std::sync::Arc::default(),
            server_info_syncer: None,
            cluster_topology: None,
            cluster_config: None,
            test_set_config_server_info: None,
            test_set_config_http_handler: None,
            cluster_diagnostics: None,
            cluster_peer: None,
            // Go's Domain reports `serverIDForStandalone` until etcd assigns
            // one (`domain.go:752-753`), and the connection-ID allocator
            // encodes that same value, so `KILL` recognizes local
            // connections. A cluster node replaces this through
            // `set_server_info_syncer`.
            server_id_getter: Arc::new(|| tidb_globalconn::SERVER_ID_FOR_STANDALONE),
            cluster_schema_version: None,
            latest_info_schema: None,
            take_snapshot: None,
            index_usage_collector: Arc::new(tidb_stats_handle_usage_indexusage::Collector::new()),
            session_index_usage_collector: None,
            data_lock_waits: None,
            tiflash_client: None,
            historical_read_provider: None,
            statement_txn_activator: None,
            snapshot_schema_provider: None,
            min_safe_ts_provider: None,
            stale_timestamp_provider: None,
            stale_tso_now: None,
            successful_compiles: 0,
            snapshot_schema: None,
            statement_snapshot: None,
            restricted_sql_executor: None,
            restricted_sql_issuer: std::sync::Arc::default(),
            inspection_table_cache: std::sync::Arc::default(),
            prefetched_point_plans: Vec::new(),
            point_plan_val: None,
            column_stats_usage: None,
            analyze_status: None,
            approximate_table_counts: std::sync::Arc::new(
                tidb_pdhelper::NoPdApproximateTableCounts::default(),
            ),
            table_storage_stats: None,
            bdr_role_store: None,
            global_ids: None,
            regions: std::sync::Arc::new(tidb_kv::region_map::LocalRegionStore::default()),
            ddl_job_history_store: None,
            statement_handles: StatementHandles::default(),
            stats_collector: None,
            txn_writes: std::sync::Arc::default(),
            mdl_related_tables: None,
            mdl_statement_locks: MdlStatementLocks::Off,
            mdl_tables_recorded_by_plan_cache: false,
            mdl_statement_tables: std::sync::Arc::default(),
            exec_ctx: tidb_gocontext::Context::background(),
            refresh_plan_input: None,
            statement_var_cache: std::cell::RefCell::new(None),
            cost_env_cache: std::cell::RefCell::new(None),
            prepared_plan_cache_environment_cache: std::cell::RefCell::new(None),
            published_last_insert_id: Arc::default(),
            retry_info: Arc::default(),
            retrying_statement: false,
            stmt_rc_check_ts: false,
            stmt_txn_plan_advisor: None,
            stmt_provider_started: false,
            lent_txn: None,
            last_commit_ts_cell: std::sync::Arc::default(),
            stmt_weak_consistency: false,
            row_id_shards: Arc::default(),
            non_prepared_plan_cache: non_prepared_plan_cache::NonPreparedPlanCache::default(),
            plan_cache_rebuild: tidb_executor::SessionPlanCache::default(),
            plan_cache_invalidation,
            stats_handle,
            parse_warnings: None,
            statement_parse_warnings: Vec::new(),
            tiflash_fallback: false,
            last_result_output_names: tidb_datatype::OutputNames::default(),
            last_result_current_db: String::new(),
            user_vars: tidb_variable::user_vars::UserVars::new(),
            readonly_user_vars: Arc::default(),
            sequence_last_values: Arc::default(),
            statement_boundary_open: false,
            context_of_stmt_reset: false,
            process: None,
            has_process_priv: false,
            privileges: None,
            privilege_extras: identity::PrivilegeExtras::default(),
            session_extensions: tidb_extension::SessionExtensions::default(),
            extension_statement: None,
            privilege_bypassed: false,
            domain_process_registry: None,
            prepared_statements: prepared_statements::PreparedStore::default(),
            protocol_session_states: Default::default(),
            prepared_params: None,
            session_bindings: binding::SessionBindings::default(),
            global_binding_source: crate::binding_arm::GlobalBindingSource::Storage,
            global_binding_writer: None,
            pushdown_blacklists: blacklist::PushdownBlacklists::default(),
            client_local_file_reader: None,
            planned_apply: Arc::default(),
            stmt_ctx_shared: Arc::default(),
            statement_commit_details: Arc::default(),
            txn_fair_locking: (false, false),
            telemetry_info: Arc::default(),
            builtin_function_usage: Arc::default(),
            wait_lock_lease_time: std::time::Duration::ZERO,
            mpp_query_info: Arc::default(),
            external_mpp_query_scope: false,
            mpp_attempt_completed: false,
            process_plan_info: Arc::default(),
            mv_refresh_observer: None,
            phase_durations: Default::default(),
            sql_cpu_usages: Arc::default(),
            cursor_tracker: tidb_session_cursor::CursorTracker::new(),
            statement_plan_cache_unqualified: Arc::default(),
            last_ruv2_metrics: None,
            binary_prepared_execution: false,
            in_execute: false,
            executing_preprocessed: false,
            executing_snapshot_ts_evaluator: None,
            current_plan_nil: false,
            pending_explain_analyze: None,
            store_keyspace_id: node.keyspace_id(),
            keyspace: node.keyspace_context(),
            node: Some(node),
            cross_ks: false,
        }
    }

    fn reset_mpp_query_info(&mut self) {
        if let Some(info) = Arc::get_mut(&mut self.mpp_query_info) {
            info.reset();
        } else {
            // A retained, closed record set must not share the next query's state.
            self.mpp_query_info = Arc::default();
        }
    }

    /// Holds MPP identity across all attempts owned by the cluster runner.
    #[doc(hidden)]
    pub fn begin_external_mpp_query_scope(&mut self) {
        self.external_mpp_query_scope = true;
        self.mpp_attempt_completed = false;
    }

    /// Retires a completed/failed query after the retry decision. A successful
    /// open record set still owns the query until its later Close.
    #[doc(hidden)]
    pub fn end_external_mpp_query_scope(&mut self, failed: bool) {
        self.external_mpp_query_scope = false;
        if failed || self.mpp_attempt_completed {
            self.reset_mpp_query_info();
        }
        self.mpp_attempt_completed = false;
    }

    /// Starts one server-owned execution attempt. `notify` is false for a
    /// PREPARE metadata probe, which builds no executor in Go.
    #[doc(hidden)]
    pub fn begin_external_executor_breakpoint_scope(&mut self, notify: bool) {
        self.external_executor_breakpoint_scope = true;
        self.executor_first_run_breakpoint
            .store(!notify, std::sync::atomic::Ordering::Release);
    }

    /// Ends the server-owned execution-attempt scope.
    #[doc(hidden)]
    pub fn end_external_executor_breakpoint_scope(&mut self) {
        self.external_executor_breakpoint_scope = false;
    }

    /// Notifies at a cluster pre-lock, which is executor execution in Go but
    /// must precede the fused Rust session runner to carry the locked value.
    #[doc(hidden)]
    pub fn notify_before_executor_first_run(&self) {
        self.end_compile();
        if self
            .executor_first_run_breakpoint
            .swap(true, std::sync::atomic::Ordering::AcqRel)
        {
            return;
        }
        tidb_breakpoint::inject(self, tidb_sessiontxn::failpoint::BREAK_POINT_BEFORE_EXECUTOR_FIRST_RUN);
    }
}

impl tidb_context::ValueStoreContext for Session {
    type Key = str;

    fn set_value(&mut self, key: &Self::Key, value: Box<dyn std::any::Any + Send + Sync>) {
        self.context_values.insert(key.to_owned(), value);
    }

    fn value(&self, key: &Self::Key) -> Option<&(dyn std::any::Any + Send + Sync)> {
        self.context_values.get(key).map(Box::as_ref)
    }

    fn clear_value(&mut self, key: &Self::Key) {
        self.context_values.remove(key);
    }

    fn get_domain(&self) -> Option<&dyn std::any::Any> {
        None
    }
}

impl Drop for Session {
    fn drop(&mut self) {
        // A session over a booted domain closes inside its node connection,
        // which owns the transaction, pins and the table locks Go's
        // `session.Close` releases through the DDL (`UnlockTables`); a
        // session without a node cannot have taken one.
        self.node_conn().close();
        self.statement_stats.set_finished();
        if let Some(collector) = &self.session_index_usage_collector {
            collector
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .flush();
        }
        if let Some(collector) = &self.stats_collector {
            collector.delete();
        }
        self.advisory_locks.release_all();
        self.advisory_locks.reset_owner_id();
        // Go `session.Close`'s `WithdrawAllPreparedStmt`.
        self.vars.withdraw_all_prepared_stmt();
        // Go `session.Close`: ANALYZE attached the session's MemTracker to
        // `GlobalAnalyzeMemoryTracker`; a closed session leaves it.
        self.session_memory.session_tracker().detach();
        self.session_memory.session_disk_tracker().detach();
    }
}



mod account;
mod account_password;
use tidb_bindinfo::binding;
mod batch_dml;
mod binding_arm;
mod broadcast_keyspace;
mod compiler_session;
mod stmt_ctx_session;
mod tiflash_cluster;
mod execute_prepared;
mod field_list;
mod prepare_build;
pub use binding_arm::GlobalBindingWriter;
use tidb_executor::blacklist;
/// Go `pkg/testkit` for this crate's tests and its integration suites.
#[cfg(any(test, feature = "testkit"))]
pub mod testkit;
pub mod bootstrap;
mod classify;
pub mod session_errors;
mod ddl_jobs;
pub mod ddl_service;
pub mod domain_services;
pub mod stored_state_service;
pub mod analyze_service;
mod import_into;
pub mod import_query;
mod load_data;
pub mod stats_statement_service;
mod admission;
mod session_keyspace;
mod dispatch;
mod gcutil;
mod mview_session;
pub mod restricted_sql;
mod session_telemetry;
pub mod session_log;
mod session_metrics;
mod identity;
pub mod load_stats_arm;
mod perfschema_retriever;
use tidb_executor::compiler::non_prepared_plan_cache;
mod nontransactional;
mod noop;
mod observation;
use tidb_executor::compiler::prepared_ast;
use tidb_executor::compiler::prepared as prepared_statements;
pub mod session_states;
mod record_set;
mod session_plan_cache;
use record_set::StatementCompletion;
pub use record_set::{SessionRecordSet, StatementExecution};
use tidb_executor::record_set::OpenedStatement;
use tidb_executor::record_set::StatementRecordSet;
mod resource_group;
mod table_lock;
mod temptable;
pub use table_lock::ClusterDdlLockEffect;
pub mod domain;
pub mod lazy_transaction;
pub mod statement_lifecycle;
pub mod store_session;
pub mod txn_manager;
pub mod txn_mode;
mod txn;
pub use txn::{
    HistoricalRead, HistoricalReadProvider, SnapshotSchemaProvider, StatementTxnActivator,
    TxnManagerOps,
};
mod user_table;
mod variables;
mod warnings;
pub(crate) use classify::{
    statement_kind_of, StatementKind,
};
pub use classify::StmtKind;
pub use prepared_ast::PreparedAst;
#[cfg(test)]
pub(crate) use tidb_datatype::datum_text::sysvar_datum_text as datum_text;
use tidb_context::SqlWarn;
use tidb_context::WarningLevel;
// The crate's unit-test modules, one sorted list (`test_modules.rs`).
#[cfg(test)]
include!("test_modules.rs");
mod process_arm;
mod show;
mod plan_replayer;
mod calibrate_resource;
mod query_watch;
use tidb_variable::vars;
use tidb_domain::global_sysvars::GlobalSysvars;
pub use vars::{SessionVars, VarError};

/// The node's latest published schema as Go's
/// `tryLockMDLAndUpdateSchemaIfNecessary` reads it: `GetLatestISWithoutSessExt`
/// and `table.TableFromMeta` over the node's allocators.
pub trait LatestInfoSchema: Send + Sync {
    /// Go `GetLatestISWithoutSessExt`.
    fn latest(&self) -> Arc<SessionExtendedInfoSchema>;

    /// The latest schema's version.
    fn schema_meta_version(&self) -> i64 {
        self.latest().schema_meta_version()
    }

    /// The latest schema's version while its names resolve as in `image`.
    fn version_of_image(&self, image: &tidb_infoschema::CatalogImage) -> Option<i64> {
        self.latest().version_of_image(image)
    }
    /// Lends the index view of [`Self::latest`].
    fn read_latest_index_schema(&self, read: &mut dyn FnMut(&Arc<tidb_infoschema::table_source::LatestIndexSchema>)) {
        read(self.latest().latest_index_schema());
    }
    /// Go `table.TableFromMeta(autoid.NewAllocatorsFromTblInfo(.., dbID, info), info)`.
    ///
    /// # Errors
    /// The table cannot be built on this node.
    fn table_from_meta(
        &self,
        info: &tidb_model::TableInfo,
        db_id: i64,
    ) -> Result<tidb_table::tables::TableCommon, String>;
}

/// Go `SQLKiller` as client-go's `KillSignalHandler`: `HandleSignal` (which
/// also probes the connection) and its kill error, carried as the signal the
/// store driver maps back to Go's error (`ToTiDBErr`).
struct SqlKillerSignalHandler(Arc<tidb_sqlkiller::SqlKiller>);

impl tikv_client::kv::KillSignalHandler for SqlKillerSignalHandler {
    fn handle_signal(&self) -> tikv_client::Result<()> {
        match self.0.handle_signal() {
            None => Ok(()),
            Some(_) => Err(tikv_client::Error::QueryInterruptedWithSignal(
                tikv_client::error::QueryInterruptedWithSignalError {
                    signal: self.0.signal.load(std::sync::atomic::Ordering::SeqCst),
                },
            )),
        }
    }
}

impl Session {
    /// The session's SQL killer (Go `SessionVars.SQLKiller`), where the
    /// connection installs its liveness probe.
    #[must_use]
    pub fn sql_killer(&self) -> Arc<tidb_sqlkiller::SqlKiller> {
        Arc::clone(self.session_memory.sql_killer())
    }

    /// Go `SessionVars.KVVars`' kill half: the killer's signal and the
    /// killer itself as client-go's `KillSignalHandler`
    /// (`vars.KVVars.KillSignalHandler = &vars.SQLKiller`).
    #[must_use]
    pub fn kv_kill_signal(&self) -> tidb_store_driver_txn::session_commit_protocol::KvKillSignal {
        let killer = self.session_memory.sql_killer();
        let mut cached = self.statement_handles.kv_kill_signal.borrow_mut();
        match &*cached {
            Some(signal) if Arc::ptr_eq(&signal.killed, &killer.signal) => signal.clone(),
            _ => {
                let signal = tidb_store_driver_txn::session_commit_protocol::KvKillSignal {
                    killed: Arc::clone(&killer.signal),
                    handler: Arc::new(SqlKillerSignalHandler(Arc::clone(killer))),
                };
                *cached = Some(signal.clone());
                signal
            }
        }
    }

    /// Go `SessionVars.KVVars`: the backoff knobs of the session's variables
    /// and its kill signal and handler. One value until a variable changes
    /// one of them.
    pub(crate) fn kv_vars(&self) -> tidb_kv::KvVars {
        let generation = self.vars.generation();
        let mut cached = self.statement_handles.kv_vars.borrow_mut();
        if let Some((kept_generation, kept)) = &*cached {
            if *kept_generation == generation && Arc::ptr_eq(&kept.0.killed, &self.session_memory.sql_killer().signal) {
                return kept.clone();
            }
        }
        let kill_signal = self.kv_kill_signal();
        let options = self.txn_options_from_vars();
        let mut vars = tikv_client::Variables::new(kill_signal.killed);
        vars.backoff_lock_fast = options.backoff_lock_fast;
        vars.backoff_weight = options.backoff_weight;
        vars.disable_txn_file = options.disable_txn_file;
        vars.txn_file_min_mutation_size = options.txn_file_min_mutation_size;
        vars.kill_signal_handler = Some(kill_signal.handler);
        let kept = match cached.take() {
            Some((_, kept)) if kept.same(&vars) => kept,
            _ => tidb_kv::KvVars(Arc::new(vars)),
        };
        *cached = Some((generation, kept.clone()));
        kept
    }

    /// Starts the cancellation lifetime for the next wire command.
    #[must_use]
    pub fn begin_query_cancellation(&self) -> tidb_sqlkiller::StatementCancellation {
        self.session_memory.begin_query_cancellation()
    }

    /// Starts one wire command: its kill also ends the store requests the
    /// command waits for (Go server `killQuery`).
    #[must_use]
    pub fn begin_command(&self) -> tidb_variable::mem_quota::CommandCancellation {
        self.session_memory.begin_command()
    }

    /// Captures the internal session's live process and a fresh cancellation scope.
    pub fn system_process(&self) -> Option<process::SystemProcess> {
        self.process
            .as_ref()
            .map(|guard| guard.system_process(self.begin_query_cancellation()))
    }

    /// The live transaction timestamp authority used by storage integration.
    #[must_use]
    pub fn current_tso(&self) -> &tidb_exprctx::CurrentTso {
        // Go `SessionVars.TxnCtx.StartTS`, shared with statement contexts so
        // a lazily opened cluster snapshot becomes visible inside the
        // statement that opened it.
        &self.vars.current_tso
    }

    /// Go `SessionVars`' planning-phase clocks, shared with the transaction
    /// tier that waits for the statement's timestamp (`DurationWaitTS`).
    #[must_use]
    pub fn phase_durations(&self) -> tidb_variable::phase_durations::SessionPhaseDurations {
        self.phase_durations.clone()
    }

    /// Where the cluster tier publishes the open pessimistic transaction's
    /// for-update timestamp (Go `TransactionContext.SetForUpdateTS`).
    pub fn current_for_update_ts(&self) -> &tidb_exprctx::CurrentTso {
        &self.current_for_update_ts
    }

    /// Records the running autocommit statement's transaction start
    /// timestamp before its tier clears [`Self::current_tso`], for the
    /// statement's completion (Go `FinishExecuteStmt` reads `TxnCtx.StartTS`
    /// before the next statement replaces the transaction context).
    pub fn record_statement_txn_start_ts(&mut self, start_ts: u64) {
        self.statement_txn_start_ts = start_ts;
    }

    /// Go `ConnectionInfo.Attributes`: the connection attributes the client
    /// sent in its handshake response.
    pub fn set_connection_attributes(
        &mut self,
        attributes: std::collections::BTreeMap<String, String>,
    ) {
        // Go `clientConn.attrs`, which `Server.GetConAttrs` reads.
        if let Some(process) = &self.process {
            process.registry().set_conn_attrs(process.id(), attributes.clone());
        }
        self.connection_attributes = attributes;
    }

    /// Retains transaction observation at the physical storage boundary.
    pub fn transaction_observer(&self) -> Option<process::ProcessTransactionObserver> {
        self.process
            .as_ref()
            .map(process::ProcessGuard::transaction_observer)
    }

    /// Updates the live `TIDB_TRX` row from the cluster transaction's native
    /// MemBuffer authority.
    pub fn publish_transaction_buffer_metrics(&self, keys: usize, bytes: u64) {
        let Some(process) = self.process.as_ref() else {
            return;
        };
        process.transaction_buffer_metrics(
            u64::try_from(keys).unwrap_or(u64::MAX),
            i64::try_from(bytes).unwrap_or(i64::MAX),
        );
    }

    /// Enters or leaves Go's `TxnLockAcquiring` state around one synchronous
    /// pessimistic `LockKeys` call.
    /// [`Self::publish_transaction_lock_waiting`] as an observer a statement's
    /// executors can hold (Go `LazyTxn.LockKeys`'s state updates).
    pub fn transaction_lock_state_observer(
        &self,
    ) -> Option<tidb_sessionctx::select_lock::LockStateObserver> {
        let process = self.process.as_ref()?.transaction_updater();
        Some(tidb_sessionctx::select_lock::LockStateObserver::new(
            move |waiting| {
                process.transaction_lock_waiting(waiting);
            },
        ))
    }

    /// Publishes whether the transaction waits on a lock to the process list.
    pub fn publish_transaction_lock_waiting(&self, waiting: bool) {
        let Some(process) = self.process.as_ref() else {
            return;
        };
        process.transaction_lock_waiting(waiting);
    }

    /// Binds the node's server-info syncer, which is what
    /// `information_schema.TIDB_SERVERS_INFO` reads.
    pub fn set_server_info_syncer(
        &mut self,
        syncer: std::sync::Arc<tidb_domain_serverinfo::serverinfo_syncer::Syncer>,
    ) {
        let info = syncer.get_local_server_info();
        self.server_id_getter = info.static_info.server_id_getter.unwrap_or_else(|| {
            let id = info.static_info.json_server_id;
            Arc::new(move || id)
        });
        self.cluster_topology = Some(Arc::new(
            tidb_domain::cluster_topology::ClusterTopology::new(Arc::clone(&syncer), None),
        ));
        self.server_info_syncer = Some(syncer);
        self.statement_handles.tiflash_cluster = std::sync::OnceLock::new();
    }

    /// Go `SessionVars.GetReplicaRead`: replica read only serves a read-only
    /// statement (`StmtCtx.IsReadOnly`) that reads without timestamp checks
    /// (`StmtCtx.RCCheckTS`, `tidb_rc_write_check_ts`); then the statement
    /// hint wins over the domain switch. Planner eligibility and execution
    /// must use the same decision.
    fn effective_replica_read(
        &self,
        mode: tidb_kv::ReplicaReadType,
        read_only: bool,
    ) -> tidb_kv::ReplicaReadType {
        if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/sessionctx/variable/GetReplicaReadUnadjusted").is_some() {
            return mode;
        }
        if !read_only || self.stmt_rc_check_ts() || self.vars.rc_write_check_ts() {
            return tidb_kv::ReplicaReadType::Leader;
        }
        if self.stmt_hints.has_replica_read_hint {
            return tidb_kv::ReplicaReadType::from_raw(self.stmt_hints.replica_read);
        }
        if mode == tidb_kv::ReplicaReadType::ClosestAdaptive
            && self
                .cluster_topology
                .as_ref()
                .is_some_and(|topology| !topology.adaptive_enabled())
        {
            tidb_kv::ReplicaReadType::Leader
        } else {
            mode
        }
    }

    /// Installs the process's shared internal HTTP configuration retriever.
    /// Go `tk.Session().SetValue(executor.TestSetConfigServerInfoKey, f)`.
    pub fn set_test_set_config_server_info(&mut self, server_info: TestSetConfigServerInfo) {
        self.test_set_config_server_info = Some(server_info);
    }

    /// Go `tk.Session().SetValue(executor.TestSetConfigHTTPHandlerKey, f)`.
    pub fn set_test_set_config_http_handler(&mut self, handler: TestSetConfigHttpHandler) {
        self.test_set_config_http_handler = Some(handler);
    }

    /// The client `CLUSTER_CONFIG` reads each server through.
    pub fn set_cluster_config_client(
        &mut self,
        client: Arc<tidb_executor::cluster_config::ClusterConfigClient>,
    ) {
        self.cluster_config = Some(client);
    }

    /// Installs the process's shared diagnostics gRPC client, which the
    /// server-info and log cluster tables read through.
    pub fn set_cluster_diagnostics_client(
        &mut self,
        client: Arc<tidb_executor::cluster_diagnostics::ClusterDiagnosticsClient>,
    ) {
        self.cluster_diagnostics = Some(client);
        self.statement_handles.tiflash_cluster = std::sync::OnceLock::new();
    }

    /// Installs the shared outgoing TiDB coprocessor capability.
    pub fn set_cluster_peer_client(
        &mut self,
        client: Arc<tidb_executor::cluster_peer::ClusterPeerClient>,
    ) {
        self.cluster_peer = Some(client);
    }

    /// Installs process-owned topology and replica-read policy.
    pub fn set_cluster_topology(
        &mut self,
        topology: Arc<tidb_domain::cluster_topology::ClusterTopology>,
    ) {
        self.cluster_topology = Some(topology);
    }

    /// The `host:port` Go persists as an analyze job's instance, or
    /// `unknown` when server-info discovery is unavailable.
    #[must_use]
    pub fn analyze_job_instance(&self) -> String {
        self.server_info_syncer.as_ref().map_or_else(
            || "unknown".to_owned(),
            |syncer| {
                let info = syncer.get_local_server_info();
                tidb_domain_serverinfo::serverinfo_syncer::join_host_port(
                    &info.static_info.ip,
                    info.static_info.port,
                )
            },
        )
    }


    fn build_mdl_related_table_recorder(
        &self,
        mode: MdlStatementLocks,
    ) -> Option<tidb_variable::MdlRelatedTableRecorder> {
        // The transaction's tables follow the latest schema, and every table
        // the statement was found to use is bound before planning. One only
        // the planner reaches has not been refreshed: at 0 it holds back
        // every DDL, and the next statement that names it refreshes it.
        let refreshes = self.latest_info_schema_for_mdl().is_some();
        let sink = self.mdl_related_tables.clone()?;
        let locked = self.mdl_statement_tables.clone();
        let version = self.cluster_schema_version.clone();
        let process = self
            .process
            .as_ref()
            .map(tidb_sessmgr::ProcessGuard::transaction_updater);
        Some(std::sync::Arc::new(move |table_id: i64| {
            // Go `tryLockMDLAndUpdateSchemaIfNecessary`'s internal-session
            // skips (fd418040e3b); the DDL framework tables have reserved IDs.
            if mode.skips_lock(|| is_ddl_system_table_id(table_id), || sink.related_table(table_id).is_some(), |read_only| {
                sink.record_skipped(table_id, read_only);
            }) {
                return;
            }
            if !locked.write().insert(table_id) {
                return;
            }
            sink.record_table(table_id, version.as_ref().filter(|_| !refreshes).map_or(0, |source| source()));
            if let Some(process) = &process {
                process.transaction_related_table(table_id);
            }
        }))
    }

    /// The latest schema Go `tryLockMDLAndUpdateSchemaIfNecessary` refreshes
    /// a table from, past its early returns: no MDL, a `tidb_snapshot`
    /// schema, a staleness transaction.
    pub(crate) fn latest_info_schema_for_mdl(&self) -> Option<&std::sync::Arc<dyn LatestInfoSchema>> {
        self.latest_info_schema
            .as_ref()
            .filter(|_| tidb_vardef::is_mdl_enabled(false))
            .filter(|_| self.reads_current_schema())
    }

    /// Go's `SnapshotInfoschema == nil && !TxnCtx.IsStaleness`.
    pub(crate) fn reads_current_schema(&self) -> bool {
        self.snapshot_schema.is_none() && !self.is_staleness_txn()
    }

    /// The new transaction's `GetRelatedTableForReadOnly`, empty.
    pub(crate) fn enter_related_table_for_read_only(&self) -> Arc<lazy_transaction::RelatedTableForReadOnly> {
        let related = &self.statement_handles.related_table_for_read_only;
        related.enter(self.connection_id());
        Arc::clone(related)
    }

    /// What [`Session::schema_read_only_activation`] closes over, by identity.
    pub(crate) fn schema_read_only_activation_key(&self) -> [usize; 3] {
        fn addr<T: ?Sized>(handle: &std::sync::Arc<T>) -> usize {
            std::sync::Arc::as_ptr(handle) as *const () as usize
        }
        [
            self.latest_info_schema.as_ref().map_or(0, addr),
            self.statement_txn_activator.as_ref().map_or(0, addr),
            self.process.as_ref().map_or(0, tidb_sessmgr::ProcessGuard::entry_identity),
        ]
    }

    pub(crate) fn cluster_schema_version_now(&self) -> i64 {
        self.cluster_schema_version
            .as_ref()
            .map_or(0, |source| source())
    }

    /// Go's `kv.CommitHook` (`sessiontxn/isolation/base.go:531`):
    /// `func(info string, _ error) { sessVars.LastTxnInfo = info }`.
    pub(crate) fn commit_hook(&self) -> tidb_store_driver_txn::session_commit_protocol::CommitHook {
        self.commit_wait_group.commit_hook.clone()
    }

    pub(crate) fn commit_lifecycle_hooks(
        &self,
    ) -> tidb_store_driver_txn::session_commit_protocol::BackgroundGoroutineLifecycleHooks {
        self.commit_wait_group.lifecycle_hooks.clone()
    }

    /// [`Self::set_last_txn_info_started`] for the store transaction a server
    /// owns: Go `setLastTxnInfoBeforeTxnEnd` runs at the start of both
    /// `CommitTxn` and `RollbackTxn`, and only for a transaction that was
    /// activated.
    pub fn record_started_txn_info(&mut self, start_ts: u64) {
        self.set_last_txn_info_started(start_ts);
    }

    /// Go `setLastTxnInfoBeforeTxnEnd` (`pkg/session/session.go:1056-1069`):
    /// a transaction that activated but did not commit -- read-only, rolled
    /// back, stale -- records the same struct with only scope and start set,
    /// zeros included, because Go marshals the whole thing.
    ///
    /// Kept as its start timestamp and rendered when read: Go marshals the
    /// JSON at every statement that ends a transaction, though only a read of
    /// `@@tidb_last_txn_info` sees it.
    pub(crate) fn set_last_txn_info_started(&mut self, start_ts: u64) {
        self.vars.last_txn_info.set_started(start_ts);
    }

    #[cfg(test)]
    pub(crate) fn last_txn_info_value(&self) -> String {
        self.vars.last_txn_info_value()
    }

    /// The plan of the statement that just ended, until the next one starts.
    #[cfg(test)]
    pub(crate) fn last_statement_plan(&self) -> Option<std::sync::Arc<tidb_planner_core_operator_physicalop::PhysicalPlan>> {
        self.statement_handles.deferred_plans.plans().iter().rev().find_map(tidb_stmtctx::StoredPlan::get)
    }

    /// Go `recordLastDDLInfo`: the query of a DDL job this session waited for
    /// and its `job.SeqNum` (the owner's job scheduler's count of finished
    /// jobs).
    pub fn record_last_ddl_info(&mut self, query: &str, seq_num: u64) {
        self.vars.last_ddl_info = tidb_sessionstates::LastDDLInfo {
            query: query.to_owned(),
            seq_num,
        };
    }

    /// Binds where this session reports the tables its statements bind --
    /// Go `GetRelatedTableForMDL()` (`pkg/sessionctx/variable/session.go`),
    /// filled by the planner at table resolution
    /// (`pkg/planner/core/preprocess.go:2243-2270`) and read by the node's
    /// metadata-lock gate (`RemoveLockDDLJobs`). A session with no sink is a
    /// tier with no cluster DDL owner to gate.
    pub fn set_mdl_related_table_sink(&mut self, sink: std::sync::Arc<dyn MdlRelatedTableSink>) {
        self.mdl_related_tables = Some(sink);
    }

    /// Binds the node's latest published schema, which a transaction reads a
    /// table changed since it began from (see [`LatestInfoSchema`]).
    pub fn set_latest_info_schema(&mut self, source: std::sync::Arc<dyn LatestInfoSchema>) {
        self.statement_handles.related_table_for_read_only =
            Arc::new(lazy_transaction::RelatedTableForReadOnly::new(Arc::clone(&source)));
        self.latest_info_schema = Some(source);
    }

    /// Binds the node's cluster schema version, which `ADMIN SHOW DDL`
    /// reports as `SCHEMA_VER`.
    pub fn set_cluster_schema_version_source(
        &mut self,
        source: std::sync::Arc<dyn Fn() -> i64 + Send + Sync>,
    ) {
        self.cluster_schema_version = Some(source);
    }

    /// Binds Go `executor.TakeSnapshot`, which `ADMIN CREATE WORKLOAD
    /// SNAPSHOT` runs.
    pub fn set_take_snapshot(&mut self, take_snapshot: tidb_executor::admin::TakeSnapshot) {
        self.take_snapshot = Some(take_snapshot);
    }

    /// Installs the Domain-owned index-usage collector shared by every
    /// session on the node.
    pub fn set_index_usage_collector(
        &mut self,
        collector: Arc<tidb_stats_handle_usage_indexusage::Collector>,
    ) {
        self.index_usage_collector = collector;
    }

    /// Installs Go's Domain-owned session index-usage collector.
    pub fn set_session_index_usage_collector(
        &mut self,
        collector: tidb_stats_handle_usage_indexusage::SessionIndexUsageCollector,
    ) {
        self.session_index_usage_collector = Some(Arc::new(Mutex::new(collector)));
    }

    /// Installs Go's Domain-owned session statistics collector.
    pub fn set_stats_collector(
        &mut self,
        collector: std::sync::Arc<tidb_stats_handle_usage::SessionStatsItem>,
    ) {
        self.stats_collector = Some(collector);
        self.statement_handles.column_stats_usage = std::sync::OnceLock::new();
    }

    /// Publishes Go's committed `TxnCtx.TableDeltaMap` to the session collector.
    pub fn publish_table_delta(&self) {
        let delta = self.txn_writes.table_delta_map.get_delta_and_reset();
        if let Some(collector) = &self.stats_collector {
            for (table_id, item) in delta {
                if table_id > 0 {
                    collector.update(table_id, item.delta, item.count);
                }
            }
        }
    }

    /// Discards what the rolled-back transaction's rows added to Go's
    /// `TxnCtx`.
    pub fn clear_txn_writes(&self) {
        self.txn_writes.reset();
    }

    /// Clones the written rows' part of one transaction savepoint.
    #[must_use]
    pub fn txn_writes_savepoint(
        &self,
    ) -> tidb_variable::table_delta::TxnWritesSavepoint {
        self.txn_writes.get_current_savepoint()
    }

    /// Restores the written rows' part of one transaction savepoint.
    pub fn restore_txn_writes_savepoint(
        &self,
        savepoint: tidb_variable::table_delta::TxnWritesSavepoint,
    ) {
        self.txn_writes.restore_by_savepoint(savepoint);
    }

    /// Installs the same storage authority `kv.Storage.GetLockWaits` reads in
    /// Go for `information_schema.DATA_LOCK_WAITS`.
    pub fn set_data_lock_waits_provider(
        &mut self,
        provider: std::sync::Arc<dyn DataLockWaitsProvider>,
    ) {
        self.data_lock_waits = Some(provider);
    }

    /// Installs the client of the node's TiFlash stores.
    pub fn set_tiflash_client(
        &mut self,
        client: std::sync::Arc<dyn tidb_kv::tiflash_client::TiFlashClient>,
    ) {
        self.tiflash_client = Some(client);
    }

    /// Installs the node-global persisted predicate-column usage reader.
    pub fn set_column_stats_usage_provider(
        &mut self,
        provider: std::sync::Arc<dyn ColumnStatsUsageProvider>,
    ) {
        self.column_stats_usage = Some(provider);
    }

    /// Installs the node-global persisted analyze-job reader.
    /// Installs the node's `GlobalPDHelper`.
    pub fn set_approximate_table_count_provider(
        &mut self,
        provider: std::sync::Arc<dyn tidb_pdhelper::ApproximateTableCountProvider>,
    ) {
        self.approximate_table_counts = provider;
    }

    /// The reader `ANALYZE_STATUS` and `SHOW ANALYZE STATUS` read jobs from.
    pub fn set_analyze_status_provider(
        &mut self,
        provider: std::sync::Arc<dyn AnalyzeStatusProvider>,
    ) {
        self.analyze_status = Some(provider);
    }

    /// Installs the node-global restricted reader used by
    /// `information_schema.TABLES` and `PARTITIONS`.
    pub fn set_table_storage_stats_provider(
        &mut self,
        provider: std::sync::Arc<dyn TableStorageStatsProvider>,
    ) {
        self.table_storage_stats = Some(provider);
    }

    /// Installs the store that holds the cluster's BDR role.
    pub fn set_bdr_role_store(&mut self, store: std::sync::Arc<dyn BdrRoleStore>) {
        self.bdr_role_store = Some(store);
    }

    /// Installs the session's store's regions.
    pub fn set_region_store(
        &mut self,
        regions: std::sync::Arc<dyn tidb_kv::region_map::RegionStore>,
    ) {
        self.regions = regions;
    }

    /// The session's store's regions (Go `kv.SplittableStore`).
    #[must_use]
    pub fn region_store(&self) -> std::sync::Arc<dyn tidb_kv::region_map::RegionStore> {
        std::sync::Arc::clone(&self.regions)
    }

    /// Installs the session's store's global-id allocator.
    pub fn set_global_id_generator(&mut self, ids: std::sync::Arc<dyn GlobalIdGenerator>) {
        self.global_ids = Some(ids);
    }

    /// Go `meta.Mutator.GenGlobalID` in a new transaction on the session's
    /// store.
    ///
    /// # Panics
    /// On a session no store installed an allocator in, as Go's nil store.
    pub(crate) fn gen_global_id(&self) -> Result<i64, DriverError> {
        self.global_ids
            .as_ref()
            .expect("the session's store is installed by the node that opened it")
            .gen_global_id()
    }

    /// Installs the cluster store `ADMIN SHOW DDL JOBS` and
    /// `information_schema.DDL_JOBS` read.
    pub fn set_ddl_job_history_store(&mut self, store: std::sync::Arc<dyn DdlJobHistoryStore>) {
        self.ddl_job_history_store = Some(store);
    }

    /// Installs the node's DDL owner manager.
    pub fn set_ddl_owner_manager(&mut self, owner: std::sync::Arc<dyn tidb_owner::Manager>) {
        self.statement_handles.set_ddl_owner_manager(owner);
    }

    /// Whether the BDR role lives in an installed store.
    #[must_use]
    pub fn has_bdr_role_store(&self) -> bool {
        self.bdr_role_store.is_some()
    }


    /// Whether the running statement is a peer's broadcast.
    pub fn is_from_remote(&self) -> bool {
        self.from_remote
    }

    /// Go `broadcast` over this session's `kv.TiDB` client.
    pub fn broadcast(&mut self, sql: &str) -> Result<(), DriverError> {
        let ctx = self.statement_context(false);
        let viewer = self.viewer_state();
        if viewer.keyspace.is_some() {
            return self.broadcast_in_keyspace(sql);
        }
        let result = self.with_catalog_mut(|is| {
            tidb_executor::simple::broadcast(&viewer, is, &ctx, sql)
        });
        self.drain_eval_warnings(&ctx);
        result
    }


    /// Go's seven-source GetClusterServerInfo in dataForTiDBClusterInfo column order.
    #[cfg(test)]
    pub(crate) fn cluster_info_table_rows(
        &mut self,
    ) -> Result<Vec<Vec<tidb_datatype::Datum>>, DriverError> {
        let ctx = self.statement_context(false);
        let rows = self.viewer_state().cluster_info_rows(&ctx);
        self.drain_eval_warnings(&ctx);
        rows
    }

    /// Go infoschema.GetInstanceAddr uses local status identity. This does not
    /// discover peers: loss of etcd cannot relabel or hide local process rows.
    #[cfg(test)]
    pub(crate) fn cluster_instance_address(&self) -> String {
        self.viewer_state().cluster_instance_address()
    }

    /// Go `setDataForServersInfo`: one row per server `GetAllServerInfo`
    /// reports, in Go's column order.
    #[cfg(test)]
    pub(crate) fn tidb_servers_info_table_rows(
        &self,
    ) -> Result<Vec<Vec<tidb_datatype::Datum>>, DriverError> {
        self.viewer_state().set_data_for_servers_info()
    }

    /// A fresh session over a freshly booted embedded store, as Go's
    /// `testkit.CreateMockStoreAndDomain` + `CreateSession4Test`
    /// ([`Session::new_on_mock_store`]).
    #[must_use]
    pub fn new() -> Self {
        Session::new_on_mock_store()
    }

    /// A session on the store whose node keeps its accounts in `accounts`
    /// (booting one over that table when none does yet), with `accounts`
    /// attached: Go testkit's session on the store whose privilege tables a
    /// test provisioned.
    #[cfg(test)]
    pub(crate) fn on_accounts(accounts: &tidb_privilege::PrivilegeRegistry) -> Self {
        let domain = match crate::domain::mock_store::domain_of_accounts(accounts) {
            Some(domain) => domain,
            None => crate::domain::mock_store::MockStoreDomain::create_with_accounts(Some(
                accounts.clone(),
            ))
            .unwrap_or_else(|error| panic!("boot the mock store: {error}")),
        };
        let mut session = domain
            .new_session()
            .unwrap_or_else(|error| panic!("open a mock store session: {error}"));
        session.use_test_database();
        session
    }

    /// Go testkit's `CreateMockStore` + `NewTestKit`: a session over a
    /// freshly booted embedded store, whose statements run through the
    /// node's connection path (DDL as persisted jobs, writes committed
    /// through the store).
    ///
    /// # Panics
    ///
    /// When the embedded store cannot boot, as Go's testkit fails the test.
    #[must_use]
    pub fn new_on_mock_store() -> Self {
        let domain = crate::domain::mock_store::MockStoreDomain::create()
            .unwrap_or_else(|error| panic!("boot the mock store: {error}"));
        let mut session = domain
            .new_session()
            .unwrap_or_else(|error| panic!("open a mock store session: {error}"));
        session.use_test_database();
        session
    }

    /// [`Self::new_on_mock_store`] over a store booted with `lease` as its
    /// schema lease (Go `testkit.CreateMockStoreAndDomainWithSchemaLease`).
    pub fn new_on_mock_store_with_schema_lease(lease: std::time::Duration) -> Self {
        let domain = crate::domain::mock_store::MockStoreDomain::create_with_schema_lease(lease)
            .unwrap_or_else(|error| panic!("boot the mock store: {error}"));
        let mut session = domain
            .new_session()
            .unwrap_or_else(|error| panic!("open a mock store session: {error}"));
        session.use_test_database();
        session
    }

    /// [`Self::new_on_mock_store`] over a store with `nodes` TiFlash stores
    /// (Go `mockstore.WithMockTiFlash`).
    ///
    /// # Panics
    ///
    /// When the embedded store cannot boot.
    #[must_use]
    pub fn new_with_mock_tiflash(nodes: usize) -> Self {
        let domain = crate::domain::mock_store::MockStoreDomain::create_with_mock_tiflash(nodes)
            .unwrap_or_else(|error| panic!("boot the mock store: {error}"));
        let mut session = domain
            .new_session()
            .unwrap_or_else(|error| panic!("open a mock store session: {error}"));
        session.use_test_database();
        session
    }

    /// The `use test` the ported Go tests begin with (Go's `CurrentDB` starts
    /// empty): this harness's sessions select the bootstrapped `test` schema.
    fn use_test_database(&mut self) {
        self.select_database("test")
            .unwrap_or_else(|error| panic!("use test: {error:?}"));
    }

    /// Go `sctx.GetInfoSchema()`: the node's schema this session's catalog
    /// was built from.
    pub fn set_info_schema(&mut self, info_schema: Arc<tidb_infoschema::SessionExtendedInfoSchema>) {
        self.info_schema = Some(info_schema);
    }

    /// Go `SessionVars.CurrentDB`. Empty when no database is selected.
    #[must_use]
    pub fn current_database(&self) -> &str {
        &self.vars.current_db
    }

    /// Go `clientConn.useDB`: selects a schema outside the statement path.
    ///
    /// The connection front end reaches this for the handshake's initial
    /// database and for `COM_INIT_DB`, which Go both route through `useDB`.
    /// Taking the name directly instead of re-rendering `use \`name\`` keeps
    /// backquotes and other identifier syntax out of the picture entirely.
    /// The process-list row is refreshed for the same reason a statement
    /// refreshes it: a peer's `SHOW PROCESSLIST` reports the schema now
    /// selected.
    pub fn select_database(&mut self, name: &str) -> Result<(), DriverError> {
        self.use_database(name)?;
        if let Some(guard) = &self.process {
            guard
                .registry()
                .statement_finished(guard.id(), &self.vars.current_db, self.server_status_2_str_static());
        }
        Ok(())
    }

    /// Refreshes the process-list row's status snapshot after a transaction
    /// control statement. The control path bypasses the ordinary statement
    /// pipeline, so the row would otherwise keep the PREVIOUS statement's
    /// `State` text (`in transaction; autocommit` after a `ROLLBACK`) — Go's
    /// `clientConn` writes the live `SessionVars.Status` word on the control
    /// statement's own OK packet.
    ///
    /// This is Go's `SetProcessInfo(..., mysql.ComSleep, ...)` once a statement
    /// is over, which encodes the brief binary plan again with what the
    /// finished statement measured.
    /// Go `SetProcessInfo` as a statement starts: the published plan fields
    /// reset, the finished statement's plan moving to the previous slot unless
    /// its plan was nil.
    pub(crate) fn begin_process_plan_info(&mut self) {
        self.current_plan_nil = self.binary_prepared_execution;
        {
            // A session no connection drives (an internal one) never
            // releases: what the previous statement left goes now.
            self.statement_handles.deferred_plans.clear();
            // Go `SetProcessInfo` keeps the last valid plan while a
            // statement's plan is nil (a binary EXECUTE, a statement that
            // failed before it planned); any other plan replaces it.
            self.process_plan_info
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .begin_statement(&mut self.statement_handles.deferred_plans);
        }
    }

    /// Releases what statements evicted ([`StatementHandles::deferred_drops`]):
    /// the connection calls it once a response is flushed, before it waits
    /// for the next command.
    pub fn release_deferred_drops(&mut self) {
        self.statement_handles.deferred_plans.clear();
        tidb_goruntime::deferred_drop::drain();
    }

    pub(crate) fn mark_planless_statement(&self, succeeded: bool) {
        // Go `runStmt` publishes every compiled statement's plan: one this
        // port ran without a physical plan (SET, USE, DDL, transaction
        // control) has a Go plan that renders no rows, while a binary
        // EXECUTE's plan is nil and a failed one may never have planned, so
        // both keep the last valid plan.
        if !succeeded || self.current_plan_nil {
            return;
        }
        let mut cell = self
            .process_plan_info
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if cell.plan.is_none() {
            cell.explain_marker = true;
        }
    }

    fn materialize_brief_binary_plan_if_pending(&self) {
        // Go `SetProcessInfo` builds `BriefBinaryPlan` before it publishes
        // the process info: the encoding holds no lock, and readers see the
        // previous plan until then. The cell's lock is also taken by the
        // statement's RPC taggers, from the transaction's background commit
        // among others.
        let source = self
            .process_plan_info
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .brief_plan_source
            .take();
        if let Some(source) = source {
            // Rendered by its first reader, outside the lock: the finished
            // statement's plan and runtime stats no longer change.
            let mut cell = self
                .process_plan_info
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            cell.brief_binary_plan = cell.brief_binary_plan.re_encoded(source);
        }
    }

    /// Publishes the session's current schema and status to its process entry.
    pub fn refresh_process_status(&self) {
        self.materialize_brief_binary_plan_if_pending();
        if let Some(guard) = &self.process {
            guard.statement_finished(&self.vars.current_db, self.server_status_2_str_static(), self.vars.snapshot_ts());
        }
    }

    /// Selects NO schema, Go's `CurrentDB = ""`: every unqualified name is
    /// `ErrNoDB` (`Error 1046`) until a `USE` runs. A session starts in this
    /// state; `DROP DATABASE` of the current schema returns to it.
    pub fn deselect_database(&mut self) {
        self.vars.current_db = String::new();
    }

    /// Go `SimpleExec.executeUse` over this session and its schema.
    fn use_database(&mut self, name: &str) -> Result<(), DriverError> {
        let catalog = self.shared_catalog();
        let catalog = catalog.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        tidb_executor::simple::execute_use(self, &catalog, name)
    }


    /// Go `LAST_INSERT_ID()`: the first id the most recent ALLOCATING
    /// statement handed out. A statement that allocated nothing -- an explicit
    /// auto value, a table with no auto column, an UPDATE -- leaves it as it
    /// was, which is what MySQL and TiDB both do.
    #[must_use]
    pub fn last_insert_id(&self) -> u64 {
        self.vars.last_insert_id
    }

    /// Go `SessionVars.RetryInfo`.
    #[must_use]
    pub fn retry_info(&self) -> &Arc<tidb_hack::go_plain::GoPlain<tidb_sessionctx::RetryInfo>> {
        &self.retry_info
    }

    /// The id the last statement allocated, which the OK packet reports and
    /// which is 0 when the statement allocated nothing.
    #[must_use]
    pub fn statement_insert_id(&self) -> u64 {
        self.vars.statement_insert_id
    }

    /// The info string produced by the statement most recently executed.
    #[must_use]
    pub fn statement_message(&self) -> &str {
        &self.statement_message
    }

    /// The affected rows a result-set statement's terminal OK packet reports
    /// (Go `cc.ctx.AffectedRows()` in `writeEOF`).
    #[must_use]
    pub fn statement_affected_rows(&self) -> u64 {
        self.statement_affected_rows
    }

    /// Clears the statement info for command paths that do not enter the
    /// normal executor lifecycle (for example `SET` and routed DDL).
    /// Go `StatementContext.SetMessage`: the OK packet's info for this statement.
    pub(crate) fn set_statement_message(&mut self, message: String) {
        self.statement_message = message;
    }

    /// Clears the statement's info message (Go `StmtCtx.SetMessage("")`).
    pub fn clear_statement_message(&mut self) {
        self.statement_message.clear();
    }

    /// Install the domain notification owner; it survives scratch globals used by SET.
    pub fn set_global_config_syncer(
        &mut self,
        syncer: Arc<tidb_domain_globalconfigsync::GlobalConfigSyncer>,
    ) {
        self.global_config_syncer = Some(syncer);
    }

    /// The session's variables.
    #[must_use]
    pub fn vars(&self) -> &SessionVars {
        &self.vars
    }

    /// The session's variables, for a test that assigns one directly (Go
    /// `tk.Session().GetSessionVars().MemQuotaQuery = 1`).
    pub fn vars_mut(&mut self) -> &mut SessionVars {
        &mut self.vars
    }

    /// Applies one already-validated internal-session variable update.
    ///
    /// Go's statistics session reset writes the typed `SessionVars` fields
    /// directly before handing a pooled session to its caller. Keeping this
    /// narrow entry point on the session preserves that ownership boundary:
    /// server-side system sessions do not manufacture a client `SET`
    /// statement merely to synchronize their state.
    pub fn set_internal_system_var(
        &mut self,
        name: &str,
        value: impl Into<String>,
    ) -> Result<(), VarError> {
        self.vars.set_system(name, value.into()).map(|_| ())
    }

    /// Go `session.SetCollation` (`pkg/session/session.go`), which
    /// `TiDBDriver.OpenCtx` runs with the handshake's collation id before the
    /// connection authenticates. The charset and collation are written
    /// straight into the session variables, without validation and without a
    /// statement, so the login touches no statement counter, warning buffer
    /// or statement-observability state.
    ///
    /// An id outside Go's collation table is Go's `GetCharsetInfoByID` error,
    /// which fails the connection; its text is the error's whole diagnostic.
    pub fn set_collation(&mut self, collation_id: i32) -> Result<(), String> {
        let (charset, collation, error) = tidb_charset::get_charset_info_by_id(collation_id);
        if let Some(error) = error {
            // Go logs this inside `GetCharsetInfoByID`; tidb-datatype has no
            // logger, so the warning is raised by its caller here.
            tidb_log::warn(
                &format!(
                    "unable to get collation name from collation ID, return default charset and collation instead ID={collation_id}"
                ),
                &[],
            );
            return Err(error.to_string());
        }
        // If new collations are enabled, switch to the default collation if
        // this one is not supported.
        let collation = tidb_datatype::substitute_missing_collation_to_default(&collation);
        for name in [
            "character_set_client",
            "character_set_connection",
            "character_set_results",
        ] {
            if let Err(error) = self
                .vars
                .set_system_var_without_validation(name, charset.clone())
            {
                // Go `terror.Log`: logged at error level, not returned.
                tidb_log::error(&format!("encountered error: {error:?}"), &[]);
            }
        }
        self.vars
            .set_system_var_without_validation("collation_connection", collation)
            .map_err(|error| format!("{error:?}"))
    }

    /// The live `@@wait_timeout` used by the MySQL connection before reading
    /// its next command packet.
    ///
    /// The registry validates this as an unsigned seconds value before it can
    /// enter the session, so parsing here cannot depend on client input shape.
    #[must_use]
    pub fn wait_timeout(&self) -> Duration {
        // Go `getWaitTimeout`: an open transaction may idle only
        // `tidb_idle_transaction_timeout` seconds when that is set
        // (`tidbOptPositiveInt32`: anything but a positive number is unset).
        if self.in_transaction() && self.vars.idle_transaction_timeout() > 0 {
            return Duration::from_secs(self.vars.idle_transaction_timeout() as u64);
        }
        // Read once per command (Go `getSessionVarsWaitTimeout`, one
        // `systems[name]` probe). The name-to-index step is resolved once
        // for the process so the per-command read is a plain slot read.
        static INDEX: tidb_variable::sysvar::StaticSysVarIndex =
            tidb_variable::sysvar::StaticSysVarIndex::new("wait_timeout");
        let seconds = self
            .vars
            .system_value_at(INDEX.get())
            .expect("wait_timeout is a registered session variable")
            .parse::<u64>()
            .unwrap_or(tidb_vardef::defaults::DEF_WAIT_TIMEOUT as u64);
        Duration::from_secs(seconds)
    }

    /// Go's typed `SessionVars.MaxAllowedPacket`, used directly by the packet
    /// reader and expression builtins.
    #[must_use]
    pub const fn max_allowed_packet(&self) -> u64 {
        self.vars.max_allowed_packet()
    }

    /// A session over `catalog`, a schema the node built: Go
    /// `createSessionWithOpt` over the domain's infoschema. The node's
    /// connection path and internal sessions open theirs here.
    pub(crate) fn over_catalog(
        catalog: SharedCatalog,
        node: Box<crate::domain::cluster_session_node::NodeConn>,
    ) -> Self {
        Session::unbootstrapped(catalog, node)
    }

    /// Another connection to the store whose session `catalog` came from, as
    /// Go's `testkit.NewTestKit(t, store)`: a node session's catalog names
    /// its domain.
    ///
    /// # Panics
    ///
    /// When `catalog` is no store session's, or the store cannot open a
    /// session.
    #[must_use]
    pub fn with_catalog(catalog: SharedCatalog) -> Self {
        let mut session = crate::domain::mock_store::domain_of_catalog(&catalog)
            .expect("a catalog of a session on a store")
            .new_session()
            .unwrap_or_else(|error| panic!("open a mock store session: {error}"));
        session.use_test_database();
        session
    }

    /// Installs the server-owned spill policy for every statement created by
    /// this session.
    pub fn set_spill_storage(&mut self, storage: Arc<tidb_spill_storage::SpillStorage>) {
        self.session_memory.set_spill_storage(storage);
    }

    /// Installs the server-owned process memory arbitrator for statements this
    /// session starts after the authority becomes available.
    /// Go `ResetContextOfStmt`'s OOM log hook: the domain's
    /// `ExpensiveQueryHandle().LogOnQueryExceedMemQuota`.
    pub fn set_oom_log_hook(&mut self, hook: tidb_variable::mem_quota::OomLogHook) {
        self.session_memory.set_log_hook(hook);
    }

    /// Attaches the session's memory to the node's arbitrator.
    pub fn set_mem_arbitrator(&mut self, arbitrator: Arc<tidb_memory::MemArbitrator>) {
        self.session_memory.set_mem_arbitrator(arbitrator);
    }

    /// The shared catalog handle, for opening a peer session over the same
    /// schema state.
    #[must_use]
    pub fn shared_catalog(&self) -> SharedCatalog {
        SharedCatalog::clone(&self.catalog)
    }

    /// The number of `?` markers a statement carries, which
    /// `COM_STMT_PREPARE` reports to the client.
    pub fn parameter_count(&self, sql: &str) -> Result<usize, DriverError> {
        Ok(tidb_executor::parsed_parameter_count(&self.parse(sql)?))
    }

    /// Go `ExecStmt.Exec` for one statement inside the `ExecuteStmt` the
    /// connection is running: the statement's executor over this session,
    /// in the transaction context and snapshot the connection prepared.
    pub(crate) fn exec_statement_parsed(
        &mut self,
        stmt: Stmt,
        sql: &str,
    ) -> Result<StmtOutput, DriverError> {
        self.run_with_columns_using(sql, false, move |session| {
            session.execute_statement_owned(stmt, sql)
        })
        .map(|(output, _)| output)
    }

    /// Plans a bound prepared query for its result metadata without opening
    /// or draining a storage reader. Go's `PrepareExec` builds the
    /// `PlanCacheStmt` and takes its schema from the plan; it does not execute
    /// the query with NULL marker values merely to discover the columns.
    /// Keeping this operation separate from statement execution
    /// prevents a large range such as sysbench's `BETWEEN ? AND ?` from
    /// scanning its table during `COM_STMT_PREPARE`.
    pub fn plan_bound_prepared_columns(
        &mut self,
        mut statement: Stmt,
    ) -> Result<Vec<tidb_executor::adapter::ResultFieldMetadata>, DriverError> {
        if let Some(columns) = session_states::prepared_columns(&statement) {
            return Ok(crate::domain::pipeline_session::select_fields(&columns));
        }
        let parameters = tidb_executor::bound_parameter_values(&statement)?;
        // Go's expression rewriter validates and resolves variables during
        // planning, including PREPARE's metadata-only path.
        self.bind_variables(&mut statement)?;
        let Stmt::Query(query) = statement else {
            return Err(DriverError::unsupported(
                "prepared metadata requires a query statement",
            ));
        };
        let current_db = self.vars.current_db.clone();
        let ctx = self
            .statement_context(false)
            .with_prepared_params(parameters.unwrap_or_default());
        // Go `PrepareExec`: `e.Fields = colNames2ResultFields(p.Schema(),
        // p.OutputNames(), vars.CurrentDB)`.
        let (columns, names) = self.with_catalog_retrieving(&ctx, |catalog| {
            tidb_executor::prepared_query_columns(&query, catalog, &current_db, &ctx)
        })?;
        Ok(crate::domain::pipeline_session::result_set_fields(
            &columns,
            (&tidb_datatype::OutputNames::from_metadata(names), &current_db),
        ))
    }

    /// Runs an owned bound statement while reusing the prepared SQL text.
    /// Binary-protocol callers already have both values, so restoring the AST
    /// merely to obtain text would add work to every execute.
    pub fn run_parsed_bound_owned_for(
        &mut self,
        bound: tidb_ast::Stmt,
        prepared: &PreparedAst,
    ) -> Result<StmtOutput, DriverError> {
        self.run_parsed_bound_owned_with_requests(
            bound,
            prepared.sql(),
            prepared.privilege_requests(),
            prepared.uncacheable_reason(),
        )
    }

    /// [`Self::run_parsed_bound_owned_for`] with the retained definition's
    /// pieces already in hand (the text `EXECUTE` path keeps its own).
    pub(crate) fn run_parsed_bound_owned_with_requests(
        &mut self,
        bound: tidb_ast::Stmt,
        sql: &str,
        privilege_requests: &[tidb_executor::table_privilege::TablePrivilegeRequest],
        uncacheable_reason: Option<&str>,
    ) -> Result<StmtOutput, DriverError> {
        self.run_with_columns_using(sql, false, move |session| {
            session.execute_statement_parsed(bound, sql, privilege_requests, uncacheable_reason)
        })
        .map(|(output, _)| output)
    }

    /// [`Session::run`] over the statement a front end already parsed from
    /// `sql`: Go's `ExecuteStmt` takes the one `ast.StmtNode` `ParseSQL`
    /// produced, so a command's text is lexed and parsed exactly once.
    pub fn run_parsed(&mut self, stmt: Stmt, sql: &str) -> Result<StmtResult, DriverError> {
        Ok(match self.run_with_columns_parsed(stmt, sql)? {
            StmtOutput::Rows { rows, .. } => StmtResult::Rows(rows),
            StmtOutput::Affected(count) => StmtResult::Affected(count),
            StmtOutput::Done(created) => StmtResult::Done(created),
        })
    }

    /// [`Session::run_with_columns`] over an already-parsed statement.
    pub fn run_with_columns_parsed(
        &mut self,
        stmt: Stmt,
        sql: &str,
    ) -> Result<StmtOutput, DriverError> {
        self.node_conn().run_parsed_statement_output(sql, stmt)
    }

    /// Runs one SQL statement (Go `session.ExecuteStmt`): parses, dispatches by
    /// statement kind, and executes over the session catalog.
    /// Go `handleQuery`'s multi-statement admission (`conn.go:1861-1904`).
    ///
    /// The COM_QUERY text parses as a WHOLE, and a text holding more than one
    /// statement is admitted by the client's `CLIENT_MULTI_STATEMENTS`
    /// capability; without it, `@@tidb_multi_statement_mode` decides — `OFF`
    /// (the default) refuses with server error 8130, `ON` admits, and any
    /// other value is Go's `default:` arm, admitting with warning 8130. Each
    /// admitted statement's own source text — the parser records it,
    /// delimiter included — is returned for the caller to run in order.
    ///
    /// A parse failure is NOT reported here: the text is handed back whole,
    /// so the ordinary single-statement path parses it again and its error
    /// carries the session's full diagnostic shape.
    pub fn split_statements(
        &mut self,
        sql: &str,
        client_multi_statements: bool,
    ) -> Result<Vec<String>, DriverError> {
        const DISABLED: &str = "client has multi-statement capability disabled. Run SET \
                                GLOBAL tidb_multi_statement_mode='ON' after you understand \
                                the security risk";
        // Go `handleQuery` clears `InMultiStmts` for every COM_QUERY and sets
        // it once a multi-statement text is admitted.
        self.vars.in_multi_stmts = false;
        self.finish_multi_statements();
        // Go parses this text ONCE; the admission parse below is this tier's
        // second pass over every COM_QUERY. A text that provably holds exactly
        // one statement needs no admission answer from a parser -- the
        // single-statement arm returns it whole either way (parse success AND
        // parse failure both land on `vec![sql.to_owned()]`) -- so the scan
        // below skips that second pass entirely, sql_mode read included.
        if tidb_parser::is_sole_statement(sql) {
            return Ok(vec![sql.to_owned()]);
        }
        let mode = self.scanner_sql_mode();
        let Ok(statements) = tidb_parser::parse_multi_with_sql_mode_and_config(
            sql,
            mode,
            self.vars.build_parser_config(),
        ) else {
            return Ok(vec![sql.to_owned()]);
        };
        // Go `conn.go:1874`: a text that parses to ZERO statements — all
        // whitespace, comments, or bare semicolons — is answered with a plain
        // OK packet, never a syntax error. The empty list is that answer.
        if statements.is_empty() {
            return Ok(Vec::new());
        }
        let client = self.vars.build_parser_config().charset_client;
        if statements.len() == 1 {
            return Ok(vec![sql.to_owned()]);
        }
        // Go `sessVars.InMultiStmts = len(stmts) > 1`, before the
        // capability check: a refused multi-statement text is one too.
        self.vars.in_multi_stmts = true;
        if !client_multi_statements {
            match self.vars().multi_statement_mode() {
                0 => {
                    return Err(DriverError::from((&tidb_server_err::servererr_errors::ERR_MULTI_STATEMENT_DISABLED).gen_with_stack(DISABLED.to_owned())))
                }
                1 => {}
                _ => self.multi_statements.mode_warning = true,
            }
        }
        self.multi_statements.left = statements.len();
        // Each statement's exact source bytes (Go `OriginalText`), carried as
        // the whole text was for the parse each one gets again.
        Ok(statements
            .iter()
            .map(|statement| {
                tidb_parser::carry_client_sql(statement.original_text(), client).into_owned()
            })
            .collect())
    }

    /// The end of a multi-statement COM_QUERY, complete or aborted: Go's
    /// `parserWarns` lives as long as `handleQuery`, so what an aborted text
    /// did not hand to its last statement is dropped.
    pub fn finish_multi_statements(&mut self) {
        self.multi_statements = warnings::MultiStatements::default();
    }

    /// Go `ExecStmt.OutputNames` of the last statement's materialized query
    /// result, one per column, and the `CurrentDB` it opened under: the
    /// inputs of `colNames2ResultFields`. The names are empty when the
    /// statement produced no query result or its plan had none.
    #[must_use]
    pub fn last_result_output_names(&self) -> (&tidb_datatype::OutputNames, &str) {
        (&self.last_result_output_names, &self.last_result_current_db)
    }

    /// The autocommit `EXPLAIN ANALYZE` write the statement left to render
    /// once it committed.
    pub(crate) fn take_pending_explain_analyze(&mut self) -> Option<tidb_executor::AnalyzedWrite> {
        self.pending_explain_analyze.take()
    }

    /// Go `tk.ExecWithContext(ctx, sql)`: runs `sql` under `ctx`.
    pub fn exec_with_context(&mut self, ctx: &tidb_gocontext::Context, sql: &str) -> Result<StmtResult, DriverError> {
        let previous = std::mem::replace(&mut self.exec_ctx, ctx.clone());
        let result = self.run(sql);
        self.exec_ctx = previous;
        result
    }

    /// Runs `sql` and returns its rows or affected count: the tests' entry,
    /// where an ANALYZE first waits for the rows it is to count.
    pub fn run(&mut self, sql: &str) -> Result<StmtResult, DriverError> {
        #[cfg(any(test, feature = "testkit"))]
        testkit::commits_land_before_analyze(self, sql);
        Ok(match self.run_with_columns(sql)? {
            StmtOutput::Rows { rows, .. } => StmtResult::Rows(rows),
            StmtOutput::Affected(count) => StmtResult::Affected(count),
            StmtOutput::Done(created) => StmtResult::Done(created),
        })
    }

    /// Go `GetTxnWriteThroughputSLI`: returns the session's transaction-wide
    /// SLI accumulator.
    pub fn txn_write_throughput_sli(&mut self) -> &mut tidb_sli::TxnWriteThroughputSli {
        &mut self.write_sli
    }

    /// Go `ExecStmt.FinishExecuteStmt`'s read-key record: the statement's
    /// coprocessor processed keys (`ExecDetails.ScanDetail.ProcessedKeys`)
    /// reach the SLI only for a write statement that affected rows.
    pub fn add_statement_read_keys(&mut self, affected_rows: u64) {
        let processed_keys = self
            .statement_keys_read
            .load(std::sync::atomic::Ordering::Relaxed);
        if processed_keys > 0 && affected_rows > 0 {
            self.write_sli
                .add_read_keys(i64::try_from(processed_keys).unwrap_or(i64::MAX));
        }
    }

    /// Go server `addQueryMetrics`' SLI call at the end of one SQL command.
    pub fn finish_txn_write_throughput(&mut self, cost: Duration) {
        let cost = i64::try_from(cost.as_nanos()).unwrap_or(i64::MAX);
        let affected_rows = u64::try_from(self.vars.prev_row_count.max(0)).unwrap_or(0);
        let in_txn = self.in_transaction();
        self.write_sli
            .finish_execute_stmt(cost, affected_rows, in_txn);
    }

    /// Go `SessionVars.StmtCtx.MemTracker` / `DiskTracker` after a
    /// statement: the last statement's trackers, which stay in place until
    /// the next statement resets the context. `None` before any statement
    /// produced a result set.
    pub fn stmt_ctx_trackers(
        &self,
    ) -> Option<(Arc<tidb_memory::Tracker>, Arc<tidb_memory::Tracker>)> {
        self.statement_result_authority.borrow().as_ref().map(|authority| {
            let memory = authority.statement_memory();
            (Arc::clone(memory.stmt_tracker()), Arc::clone(memory.stmt_disk_tracker()))
        })
    }

    /// Go `SessionVars.MemTracker` / `DiskTracker`: the session roots the
    /// last statement's trackers hang from.
    pub fn session_trackers(
        &self,
    ) -> Option<(Arc<tidb_memory::Tracker>, Arc<tidb_memory::Tracker>)> {
        self.statement_result_authority.borrow().as_ref().map(|authority| {
            let memory = authority.statement_memory();
            (Arc::clone(memory.session_tracker()), Arc::clone(memory.session_disk_tracker()))
        })
    }

    /// Go `session.PrepareStmt`: the statement prepared for the binary
    /// protocol, its parameter count and result fields on the handle.
    pub fn prepare_stmt(
        &mut self,
        sql: &str,
    ) -> Result<crate::domain::session_api::PreparedGeneral, DriverError> {
        self.node_conn()
            .prepare_general(sql)
            .map_err(DriverError::from)
    }

    /// Go `session.ExecutePreparedStmt`: one execution of a prepared
    /// statement with `values` bound to its markers.
    pub fn execute_prepared_stmt(
        &mut self,
        statement: &crate::domain::session_api::PreparedGeneral,
        values: &[tidb_param::PreparedValue],
    ) -> Result<StmtOutput, DriverError> {
        self.node_conn().execute_prepared_output(statement, values)
    }

    /// [`Session::run_with_columns`] with the result set's fields (Go
    /// `rs.Fields()`: `colNames2ResultFields` over the plan's output names).
    pub fn run_with_fields(
        &mut self,
        sql: &str,
    ) -> Result<(Vec<tidb_executor::adapter::ResultFieldMetadata>, StmtOutput), DriverError> {
        self.node_conn().run_statement_fields(sql)
    }

    /// Like [`Session::run`], but a query result also carries its column
    /// metadata (`(name, type)` per column) for wire-protocol fronts.
    ///
    /// Captured from TiDB: a statement that fails leaves its own error in the
    /// warning buffer as an `Error`-level row, so `SHOW WARNINGS` right after
    /// a failure reports it.
    pub fn run_with_columns(&mut self, sql: &str) -> Result<StmtOutput, DriverError> {
        self.node_conn().run_statement_output(sql)
    }

    /// A read outside any statement: `body` runs over this session with a
    /// fresh committed snapshot bound to its tables (Go's
    /// `tk.Session().GetStore()` snapshot at the current timestamp).
    pub fn with_committed_snapshot<R>(
        &mut self,
        body: impl FnOnce(&mut Session) -> R,
    ) -> Result<R, DriverError> {
        self.node_conn().with_read_snapshot(body)
    }

    /// Binds a fresh committed snapshot to this session's tables and leaves
    /// it bound, for a statement opened directly on the session whose record
    /// set outlives the call; the next statement's own binding replaces it.
    pub fn bind_committed_snapshot(&mut self) -> Result<(), DriverError> {
        self.node_conn().bind_open_statement_snapshot()
    }

    /// Go testkit's `dom.StatsHandle().Update(ctx, is)` for a session on a
    /// store: its domain's stats cache reloads what `mysql.stats_meta` says
    /// changed.
    pub fn update_stats_cache(&mut self) -> Result<(), DriverError> {
        self.node().update_stats_cache()
    }

    /// Go testkit's `dom.StatsHandle().UpdateStatsCache(statstypes.CacheUpdate{
    /// Updated: tables})` on this session's node: the node's statistics
    /// cache takes `tables` as they are, and every catalog over the node
    /// plans from them.
    ///
    /// # Panics
    ///
    /// On a session with no node, which has no statistics cache.
    #[doc(hidden)]
    pub fn update_stats_cache_with(&self, tables: Vec<Arc<tidb_stats::Table>>) {
        self.node().update_stats_cache_with(tables);
    }

    /// [`Session::update_stats_cache_with`] for statistics a test built in
    /// the planner's form over `catalog`'s table (or partition)
    /// `physical_id`, turned into Go's `statistics.Table` first.
    ///
    /// # Panics
    ///
    /// When `physical_id` is no table or partition of `catalog`.
    #[doc(hidden)]
    pub fn publish_table_statistics_for_test(
        &self,
        catalog: &tidb_infoschema::SessionExtendedInfoSchema,
        physical_id: i64,
        statistics: &tidb_stats::Table,
    ) {
        let (schema, name) = catalog
            .table_names_by_id(physical_id)
            .or_else(|| catalog.find_table_by_partition_id(physical_id))
            .unwrap_or_else(|| panic!("{physical_id} is no table or partition of the catalog"));
        let Some(tidb_infoschema::TableEntry::Kv(table)) = catalog.table_in(&schema, &name) else {
            panic!("{schema}.{name} is not a stored table");
        };
        // Go's loader attaches each item's schema `Info` from `TableInfo`.
        let meta = table.meta();
        let meta = meta.read();
        let mut published = statistics.copy_as(tidb_stats::CopyIntent::AllDataWritable);
        published.hist_coll.physical_id = physical_id;
        published.is_pk_handle = table.pk_handle_offset().is_some();
        let handle_id = table
            .pk_handle_offset()
            .map(|offset| table.columns()[offset].read().id);
        for column in meta.columns.iter_deref() {
            let id = column.read().id;
            published.hist_coll.update_column(id, |item| {
                item.info = Some(column);
                item.physical_id = physical_id;
                item.is_handle = handle_id == Some(id);
            });
        }
        for index in meta.indices.iter_deref() {
            let id = index.read().id;
            published.hist_coll.update_index(id, |item| {
                item.info = Some(index);
                item.physical_id = physical_id;
            });
        }
        self.update_stats_cache_with(vec![Arc::new(published)]);
    }

    /// Go testkit's `dom.StatsHandle().DumpColStatsUsageToKV()` on this
    /// session's node: the predicate columns recorded so far reach
    /// `mysql.column_stats_usage`, where `ANALYZE ... PREDICATE` reads them.
    #[cfg(test)]
    pub(crate) fn dump_col_stats_usage_for_test(&self) {
        self.node()
            .dump_col_stats_usage()
            .unwrap_or_else(|error| panic!("dump column stats usage: {error}"));
    }

    /// Go `statstestutil.HandleNextDDLEventWithTxn` on this session's node:
    /// the statistics subscriber handles every pending DDL event (the
    /// `stats_meta` and placeholder histogram rows of a created table).
    ///
    /// # Panics
    ///
    /// On a session with no node, or when the events stay pending.
    #[doc(hidden)]
    pub fn handle_ddl_events_for_test(&self) {
        self.node()
            .handle_ddl_events()
            .unwrap_or_else(|error| panic!("handle DDL events: {error}"));
    }

    /// The `engine=tiflash` stores of this session's mock store, `(store
    /// id, address)`.
    #[doc(hidden)]
    pub fn mock_tiflash_stores_for_test(&self) -> Vec<(u64, String)> {
        self.node().mock_tiflash_stores()
    }

    /// Go `dom.DDL()` of this session's mock store.
    #[doc(hidden)]
    pub fn ddl_for_test(&self) -> Arc<dyn tidb_ddl::worker::ClusterDdl> {
        self.node().ddl()
    }

    /// Go `s.cluster.MockRegionManager` of this session's mock store.
    #[doc(hidden)]
    pub fn mock_region_manager_for_test(&self) -> Arc<tidb_unistore_tikv::region_manager::MockRegionManager> {
        self.node().mock_region_manager()
    }

    /// The domain and store of this session's mock store, for a GC worker
    /// over it (Go `gcworker.NewMockGCWorker(store)`).
    #[doc(hidden)]
    pub fn gc_worker_parts_for_test(&self) -> (Arc<tidb_domain_core::domain::Domain>, tidb_ddl::embedded_store::InProcessOpener) {
        self.node().gc_worker_parts()
    }

    /// Go `ddl.EnableTiFlashPoll(dom.DDL())` (`true`) /
    /// `ddl.DisableTiFlashPoll(dom.DDL())` (`false`).
    #[doc(hidden)]
    pub fn set_tiflash_poll_for_test(&self, enable: bool) {
        self.node().set_tiflash_poll(enable);
    }

    /// Go `dom.StatsHandle().DDL().DDLEventCh()` on this session's node.
    #[doc(hidden)]
    pub fn stats_ddl_event_ch_for_test(&self) -> tidb_goruntime::chan::Receiver<tidb_ddl_notifier::SchemaChangeEvent> {
        self.node().stats_ddl_event_ch()
    }

    /// Go testkit's `dom.StatsHandle().GetPhysicalTableStats(id, tblInfo)`
    /// on this session's node, without caching a miss's `PseudoTable`.
    #[doc(hidden)]
    pub fn stats_table_for_test(&self, physical_id: i64) -> Option<Arc<tidb_stats::Table>> {
        self.node().stats_table(physical_id)
    }

    /// Observes the requests this session's store receives (`None` removes
    /// the observer).
    #[cfg(test)]
    pub(crate) fn set_store_send_hook(&self, hook: Option<tidb_unistore::rpc::UnistoreRPCClientSendHook>) {
        self.node().set_store_send_hook(hook);
    }

    /// Go `UnistoreRPCClientResponseHook` on this session's store (`None`
    /// removes it).
    #[cfg(test)]
    pub(crate) fn set_store_response_hook(&self, hook: Option<tidb_unistore::rpc::UnistoreRPCClientResponseHook>) {
        self.node().set_store_response_hook(hook);
    }

    /// Go `mockstore.WithClientHijacker` on this session's store (`None`
    /// removes it).
    #[cfg(test)]
    pub(crate) fn set_store_client_hijacker(
        &self,
        hijacker: Option<tidb_unistore::rpc::UnistoreClientHijacker>,
    ) {
        self.node().set_store_client_hijacker(hijacker);
    }

    /// The committed value of one raw key in this session's store.
    #[cfg(test)]
    pub(crate) fn get_store_key_for_test(&self, key: &[u8]) -> Result<Option<Vec<u8>>, String> {
        self.node().get_key_for_test(key)
    }

    /// Commits the delete of one raw key into this session's store, as Go's
    /// corruption tests do through a transaction of their own.
    #[cfg(test)]
    pub(crate) fn delete_store_key_for_test(&self, key: &[u8]) -> Result<(), String> {
        self.node().delete_key_for_test(key)
    }

    /// Commits `key = value` into this session's store, as Go's corruption
    /// tests do through a transaction of their own.
    #[cfg(test)]
    pub(crate) fn put_store_key_for_test(&self, key: &[u8], value: &[u8]) -> Result<(), String> {
        self.node().put_key_for_test(key, value)
    }

    fn run_with_columns_using(
        &mut self,
        sql: &str,
        capture_result_authority: bool,
        execute: impl FnOnce(&mut Self) -> Result<StmtOutput, DriverError>,
    ) -> Result<(StmtOutput, Option<ResultMaterializationAuthority>), DriverError> {
        self.begin_statement_execution(sql)?;
        let result = execute(self);
        let result_authority = (capture_result_authority
            && matches!(&result, Ok(StmtOutput::Rows { .. })))
        .then(|| self.result_materialization_authority());
        self.finish_statement_execution(result)
            .map(|output| (output, result_authority))
    }

    /// A `clientConn` writes this session's results: an executor that takes
    /// the writer's chunk itself (Go `ExplainExec`) takes it from the
    /// allocator.
    pub fn attach_client_conn_writer(&mut self) {
        self.connection_writes_results = true;
    }

    /// Go `GetCommitWaitGroup`: the wait group for async commit and
    /// secondary lock cleanup background goroutines.
    #[must_use]
    pub fn commit_wait_group(&self) -> &std::sync::Arc<tidb_goruntime::wait_group::WaitGroup> {
        &self.commit_wait_group.group
    }

    /// The chunk an executor of the current statement took for its result's
    /// writer, if any.
    pub(crate) fn take_result_write_chunk(&self) -> Option<tidb_chunk::chunk::Chunk> {
        self.result_write_chunk
            .write()
            .take()
    }

    /// Go `writeChunks`' `rs.NewChunk(sessVars.GetChunkAllocator())` for a
    /// result built before it is written: the chunk an executor already
    /// took, else one from the allocator now, as every record set Go writes
    /// gets (none for an in-process caller or with chunk reuse off).
    pub(crate) fn result_write_chunk_for(
        &self,
        fields: &[tidb_datatype::FieldType],
    ) -> Option<tidb_chunk::chunk::Chunk> {
        if let Some(chunk) = self.take_result_write_chunk() {
            return Some(chunk);
        }
        if !self.connection_writes_results {
            return None;
        }
        self.statement_pool_chunk(fields)
    }

    /// Go `reuseHookAllocator.Alloc`'s hook for a draw from the running
    /// statement's pool, taken without the chunk: the pool is still valid
    /// and can reuse columns.
    pub(crate) fn mark_result_write_alloc(&self) {
        let pool = self
            .statement_chunk_pool
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone();
        if let Some((valid, allocator)) = pool {
            if valid.load(std::sync::atomic::Ordering::Relaxed) && allocator.check_reuse_alloc_size() {
                self.use_chunk_alloc.store(true, std::sync::atomic::Ordering::Relaxed);
            }
        }
    }

    /// Go `SessionVars.GetChunkAllocator().Alloc(fields, InitChunkSize,
    /// MaxChunkSize)`: a chunk from the running statement's pool while it is
    /// valid (none once the planner cleared it, or with chunk reuse off).
    pub(crate) fn statement_pool_chunk(
        &self,
        fields: &[tidb_datatype::FieldType],
    ) -> Option<tidb_chunk::chunk::Chunk> {
        let pool = self
            .statement_chunk_pool
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone();
        let (valid, allocator) = pool?;
        if !valid.load(std::sync::atomic::Ordering::Relaxed) {
            return None;
        }
        // Go `SessionVars.InitChunkSize` and `MaxChunkSize`.
        let (init_cap, max_chunk_size) = (self.vars.init_chunk_size(), self.vars.max_chunk_size());
        Some(allocator.alloc(fields, init_cap, max_chunk_size).into_pooled_chunk())
    }

    /// Go `clientConn.dispatch` / `handleQuery`: reset and install the pool
    /// once per client command. TraceExec.executeChild is inside that command.
    fn reset_chunk_allocator(&mut self) {
        if self.nested_chunk_alloc {
            return;
        }
        // Go `conn.handleQuery`'s `SetAlloc(cc.chunkAlloc)` for this statement.
        self.chunk_pool_valid.store(self.vars.enable_reuse_chunk(), std::sync::atomic::Ordering::Relaxed);
        // Go `clientConn.dispatch`'s tail for the previous statement:
        // `ClearAlloc(&cc.chunkAlloc, err != nil)` (a failed statement's
        // allocator is replaced) then `cc.chunkAlloc.Reset()`, which hands
        // the columns its chunks held back to the pool for this statement.
        self.take_result_write_chunk();
        if std::mem::take(&mut self.chunk_alloc_failed) {
            self.chunk_alloc = tidb_chunk::alloc::ChunkAllocator::new();
        }
        tidb_chunk::alloc::Allocator::reset(&self.chunk_alloc);
    }

    // Go resets statement state before executor construction. Keep this
    // boundary separate from completion, which belongs to record-set close
    // for queries and to execution itself for statements without results.
    fn begin_statement_execution(&mut self, sql: &str) -> Result<(), DriverError> {
        if std::mem::take(&mut self.context_of_stmt_reset) {
            return Ok(());
        }
        self.reset_for_retry();
        if std::mem::take(&mut self.retrying_statement) {
            return Ok(());
        }
        self.mdl_tables_recorded_by_plan_cache = false;
        // The new `StmtCtx` below starts with no warnings: any the stash
        // still holds belong to an earlier statement, maybe another session's.
        drop(tidb_context::fold_warnings::take_fold_warnings());
        // Go `ResetContextOfStmt`'s new `StmtCtx`, once per statement (an
        // EXECUTE's included) and before `Compile`. Reuse in place when the
        // preceding statement's `StmtContext` has already dropped.
        if let Some(shared) = Arc::get_mut(&mut self.stmt_ctx_shared) {
            shared.reset_in_place();
        } else {
            self.stmt_ctx_shared = Arc::default();
        }
        // Go's `NewRuntimeStatsColl(reuseObj)` at this boundary.
        self.vars
            .get_or_init_cached_stmt_ctx(tidb_sessionctx::CachedStmtCtx::new)
            .begin_statement();
        self.begin_process_plan_info();
        // Go's fresh `StmtCtx.StaleTSOProvider` per statement.
        self.stale_tso_now = None;
        self.check_sandbox_mode(sql)?;
        self.begin_statement_observation(sql);
        self.publish_statement_start(sql);
        // Go `session.ExecuteStmt`, after `LazyTxn.onStmtStart`.
        tidb_failpoint::inject("github.com/pingcap/tidb/pkg/session/mockStmtSlow", |value| {
            if sql.contains("/* sleep */") {
                tidb_goruntime::proc::sleep(std::time::Duration::from_millis(
                    value.as_int().unwrap_or_default().max(0) as u64,
                ));
            }
        });
        // Go's `ResetContextOfStmt` promotes the PRECEDING statement's
        // publication into the `Prev*` fields the next statement reads, so
        // the promotion happens at the boundary, once, for every statement.
        // A routed statement opened its boundary with its observation.
        if self.routed_statement_observation_depth == 0 {
            self.promote_plan_origin();
        }
        // Go `ExchangeChunkStatus`, at the same `ResetContextOfStmt` boundary.
        self.vars.pre_use_chunk_alloc =
            self.use_chunk_alloc.swap(false, std::sync::atomic::Ordering::Relaxed);
        self.reset_chunk_allocator();
        Ok(())
    }

    /// Go `ResetContextOfStmt` promotes `FoundInPlanCache` and
    /// `FoundInBinding` into their `Prev*` fields, which is why
    /// `select @@last_plan_from_cache` reports the statement BEFORE it.
    pub(crate) fn promote_plan_origin(&mut self) {
        self.vars.prev_found_in_plan_cache = std::mem::take(&mut self.vars.found_in_plan_cache);
        self.vars.prev_found_in_binding = std::mem::take(&mut self.vars.found_in_binding);
    }

    /// Go `ExecuteStmt`'s `ResetContextOfStmt` for a binary EXECUTE: it runs
    /// once, before `Compile` looks the statement's plan up in the plan
    /// cache, and the execution that follows opens no second boundary. A
    /// boundary the sandbox refuses stays closed, and the statement's
    /// lifecycle reports the refusal.
    /// `retained` is the statement PREPARE kept when `stmt` is it: its
    /// observation defers the binding normalization to the summary.
    pub fn reset_context_of_prepared_stmt(&mut self, sql: &str, stmt: &Stmt, retained: Option<&Arc<Stmt>>) {
        self.close_context_of_prepared_stmt();
        if self.begin_statement_execution(sql).is_ok() {
            self.begin_prepared_statement_boundary_retained(stmt, None, retained);
            self.context_of_stmt_reset = true;
            self.statement_boundary_open = true;
        }
    }

    /// Go `ExecuteStmt`'s `ExecBinaryParam` under the statement context of
    /// `stmt`, the prepared statement being executed: the datums its binary
    /// parameters bind, their warnings joining the statement's.
    ///
    /// # Errors
    ///
    /// A time value or a decimal the statement refuses.
    pub(crate) fn exec_binary_param(
        &mut self,
        stmt: Option<&Stmt>,
        values: &[tidb_param::PreparedValue],
    ) -> Result<Vec<Datum>, DriverError> {
        // Most parameters read no context, so it is built for the first that does.
        let ctx = std::cell::OnceCell::new();
        let params = crate::domain::pipeline_session::exec_binary_param(values, &|| {
            ctx.get_or_init(|| match stmt {
                Some(stmt) => tidb_planner::optimize::PlanCacheContext::prepared_miss_statement_context(self, stmt),
                None => self.statement_context(false),
            })
        });
        if let Some(ctx) = ctx.into_inner() {
            self.drain_eval_warnings(&ctx);
        }
        Ok(params?)
    }

    /// The end of the statement [`Self::reset_context_of_prepared_stmt`]
    /// opened: a statement that failed before its execution began leaves no
    /// boundary open for the next one.
    pub fn close_context_of_prepared_stmt(&mut self) {
        self.context_of_stmt_reset = false;
        self.statement_boundary_open = false;
    }

    /// Go `StatementContext.ResetForRetry`: what one execution of the
    /// statement changed, so the statement can be executed again under the
    /// context `ResetContextOfStmt` gave it.
    fn reset_for_retry(&mut self) {
        self.mpp_attempt_completed = false;
        self.in_execute = false;
        self.last_result_output_names = tidb_datatype::OutputNames::default();
        if !self.external_executor_breakpoint_scope {
            self.executor_first_run_breakpoint
                .store(false, std::sync::atomic::Ordering::Release);
        }
        if let Some(previous) = self.statement_result_authority.get_mut().take() {
            // Retire before installing the next root action, even when a
            // retained authority delays Drop beyond the statement boundary.
            previous.statement_memory().finish_statement();
        }
        self.stmt_hints = tidb_hint::StmtHints::default();
        self.hints_from_cached_plan = false;
        self.statement_kind = StatementKind::Other;
        self.vars.in_set_session_states_stmt = false;
        self.statement_message.clear();
        self.statement_affected_rows = 0;
        *self
            .published_last_insert_id
            .write() = None;
    }

    /// Go `ExecStmt.Exec`'s `SetProcessInfo`: the statement a peer's
    /// `SHOW PROCESSLIST` sees.
    fn publish_statement_start(&mut self, sql: &str) {
        // A statement is visible to a peer's SHOW PROCESSLIST for exactly as
        // long as it runs, which is why the process list is updated here --
        // the one door every statement of this session goes through -- rather
        // than in one front end's command loop.
        // The process registry reuses the server-held PREPARE digest, and
        // normalizes ordinary statements only when it publishes a new one.
        // Materialize normalized SQL here only when memory arbitration needs
        // the text as well; pass its digest through to avoid a second hash.
        let arbitrated = self.session_memory.arbitrator_enabled();
        let observation = self.current_statement_observation_identity(sql);
        // Go publishes `stmtNode.Text()` (`SetProcessInfo`).
        let text = self.statement_text(sql);
        let normalized = arbitrated.then(|| {
            observation.map_or_else(
                || normalize_statement_digest(&text),
                |(normalized, digest)| (normalized.to_owned(), digest.clone()),
            )
        });
        if let Some(guard) = &self.process {
            let digest = normalized
                .as_ref()
                .map(|(_, digest)| digest.shared_str())
                .or_else(|| observation.map(|(_, digest)| digest.shared_str()));
            // Go reads these off typed `SessionVars` fields; the snapshot is
            // their parsed form, refreshed only when the variable table
            // changes, so a statement start does not re-parse five values.
            let snapshot = self.statement_var_snapshot();
            // The connection's own entry: the registry's map stays unlocked.
            guard.publish_statement_start_with_metadata(
                self.routed_statement_observation_depth == 0,
                &text,
                digest,
                self.server_status_2_str_static(),
                u64::try_from(self.current_tso().value()).unwrap_or_default(),
                &self.active_resource_group,
                &snapshot.ddl_session_alias,
                snapshot.redact_sql,
                tidb_sessmgr::processinfo::OOMAlarmVariablesInfo {
                    session_analyze_version: snapshot.analyze_version,
                    session_enabled_rate_limit_action: snapshot.rate_limit_action,
                    session_mem_quota_query: self.vars.mem_quota_query,
                },
            );
        }
        self.statement_normalized_sql = if arbitrated {
            normalized.map(|(text, _)| text)
        } else {
            None
        };
    }

    /// Go `SessionVars.MemDBFootprint`: the transaction buffer's memory tracker.
    pub fn mem_db_footprint(&self) -> Option<Arc<tidb_memory::Tracker>> {
        self.mem_db_footprint
            .read()
            .clone()
    }

    /// Go `baseTxnContextProvider.ActivateTxn`'s `MemDBFootprint.Detach()`:
    /// a new transaction no longer counts the last one's buffer.
    pub(crate) fn detach_mem_db_footprint(&self) {
        if let Some(tracker) = self
            .mem_db_footprint
            .write()
            .take()
        {
            tracker.detach();
        }
    }

    /// Go `session.SetMemoryFootprintChangeHook`'s hook: the footprint
    /// tracker (made on first use, attached to the session tracker) holds the
    /// buffer's size; `None` when `TxnTotalSizeLimit` is not the default, as
    /// Go leaves the old size-limit mechanism alone then. While the buffer's
    /// `in_stmt_buf_cleanup` holds, the size is reconciled without
    /// enforcement: ART can report previously unaccounted node allocations
    /// during cleanup; later statements use the live hook and normal memory
    /// enforcement.
    pub(crate) fn mem_db_footprint_hook(
        &self,
        in_stmt_buf_cleanup: Arc<std::sync::atomic::AtomicBool>,
    ) -> Option<Arc<dyn Fn(u64) + Send + Sync>> {
        if tidb_config::config_tree::config::get_global_config().performance.txn_total_size_limit
            != tidb_kv::DEFAULT_TXN_TOTAL_SIZE_LIMIT
        {
            return None;
        }
        let footprint = Arc::clone(&self.mem_db_footprint);
        let session = Arc::clone(self.session_memory.session_tracker());
        Some(Arc::new(move |memory: u64| {
            let mut footprint = footprint.write();
            let tracker = footprint.get_or_insert_with(|| {
                let tracker = tidb_memory::Tracker::new(tidb_memory::LABEL_FOR_MEM_DB, -1);
                tracker.attach_to(&session);
                tracker
            });
            let memory = i64::try_from(memory).unwrap_or(i64::MAX);
            if in_stmt_buf_cleanup.load(std::sync::atomic::Ordering::SeqCst) {
                tracker.replace_bytes_used_for_cleanup(memory);
            } else {
                let _ = tracker.replace_bytes_used(memory);
            }
        }))
    }

    fn finish_statement_execution(
        &mut self,
        result: Result<StmtOutput, DriverError>,
    ) -> Result<StmtOutput, DriverError> {
        let completion = result
            .as_ref()
            .map(StatementCompletion::from)
            .map_err(Clone::clone);
        self.finish_statement_state(&completion, self.stmt_ctx_shared.reading_rows());
        self.chunk_alloc_failed = result.is_err();
        result
    }

    /// Go `session.go:1955-1968`'s parse-failure half, for front ends that
    /// parse through the `&self` [`StmtCtx::parse_statement`] door and
    /// surface the error without entering the statement lifecycle: the
    /// statement boundary opens a FRESH warning context (the previous
    /// statement's entries go — captured: after a failing `mid()` the next
    /// failed parse reports ONLY its own 1064) and the syntax error is
    /// appended into it, so `SHOW WARNINGS` after a failed parse reports the
    /// error row.
    /// go `ResetContextOfStmt` opens every statement with a fresh warning
    /// context: the previous statement's entries go unless this statement
    /// reports them itself. Front-end doors that bypass the session's own
    /// statement boundary (transaction control, global-variable sets) must
    /// still open that fresh context or a parse-failure row lingers.
    pub fn drop_previous_statement_warnings(&mut self) {
        self.warnings.clear();
    }

    /// Records a statement that failed to parse, as Go's `session.Parse` error
    /// path does (last query info, metrics).
    pub fn record_parse_failure(&mut self, error: &DriverError) {
        let reported = error.clone().to_mysql_error();
        self.record_parse_failure_coded(reported.code, reported.message, reported.identity);
    }

    /// [`Self::record_parse_failure`] for front ends whose parse door
    /// surfaces an already-classified error.
    pub fn record_parse_failure_coded(
        &mut self,
        code: u16,
        message: String,
        identity: Option<tidb_terror::TerrorIdentity>,
    ) {
        self.warnings.clear();
        self.append_sql_warning(SqlWarn::from_error(WarningLevel::Error, code, message, identity));
    }

    /// go `driver_tidb.go:376`: every statement error lands in the statement
    /// warning buffer (DDL 1050/1007/1008/1051/1146 et al reach SHOW
    /// WARNINGS exactly as the query door's errors do).
    pub fn record_ddl_failure(
        &mut self,
        code: u16,
        message: String,
        identity: Option<tidb_terror::TerrorIdentity>,
    ) {
        // go `driver_tidb.go:376` appends the error, but the DDL execution
        // path may have already recorded it (HandleStatusErr in the
        // executor's own error handling). Skip the duplicate so SHOW
        // WARNINGS matches go's single row.
        if self.last_row_is_error(code, &message) {
            return;
        }
        self.append_sql_warning(SqlWarn::from_error(WarningLevel::Error, code, message, identity));
    }

    /// Whether the buffer ends with this error's own row. A warning that says
    /// the same (a key too long under a lax SQL mode) is another row.
    fn last_row_is_error(&self, code: u16, message: &str) -> bool {
        self.warnings.last().is_some_and(|row| {
            row.warning_level() == WarningLevel::Error && row.code() == code && row.message() == message
        })
    }

    /// Clears the statement warning buffer (go `ResetContextOfStmt`'s
    /// per-statement fresh start for write-door statements that bypass the
    /// session's own statement boundary).
    pub fn clear_statement_warnings(&mut self) {
        self.warnings.clear();
    }

    /// Go `session.doCommit`'s cached-table step: the write locks of the
    /// cached tables the transaction wrote, held until the returned value
    /// drops; the wait counts in `StmtCtx.WaitLockLeaseTime`.
    pub(crate) fn start_cached_table_renew_lease(
        &mut self,
    ) -> Result<
        Option<crate::txn_manager::CachedTableRenewLease>,
        tidb_terror::MysqlError,
    > {
        let now = tidb_goruntime::time::Instant::now();
        let renew = crate::txn_manager::CachedTableRenewLease::start(&self.txn_cached_tables)?;
        if renew.is_some() {
            self.wait_lock_lease_time += now.elapsed();
        }
        Ok(renew)
    }

    /// Go `StmtCtx.WaitLockLeaseTime` of the running statement.
    #[must_use]
    pub fn wait_lock_lease_time(&self) -> std::time::Duration {
        self.wait_lock_lease_time
    }

    /// Go `StmtCtx.ReadFromTableCache` of the last statement.
    #[must_use]
    pub fn read_from_table_cache(&self) -> bool {
        self.stmt_ctx_shared.read_from_table_cache()
    }

    /// `reading_rows`: the statement had returned its record set, and `result`
    /// is how reading it ended.
    fn finish_statement_state(
        &mut self,
        result: &Result<StatementCompletion, DriverError>,
        reading_rows: bool,
    ) {
        // Go `FinishExecuteStmt`: "Clean the stale read flag when statement
        // execution finish", record sets included.
        self.statement_is_staleness = false;
        self.append_restricted_sql_warnings();
        self.move_parse_warnings_behind_execution(result.is_ok());
        // Go `FinishExecuteStmt`: a statement that read a cached table's
        // in-memory copy counts once.
        if self.stmt_ctx_shared.read_from_table_cache() {
            tidb_metrics::server::READ_FROM_TABLECACHE_TOTAL.inc();
        }
        // Go ExecStmt.FinishExecuteStmt clears MPPQueryInfo only at completion.
        // Retained readers are detached from the next statement's counters;
        // ordinary completion reuses the allocation. Retries never reset it.
        if self.external_mpp_query_scope {
            self.mpp_attempt_completed = true;
        } else {
            self.reset_mpp_query_info();
        }
        self.publish_statement_status(result);
        let affected_rows = match result {
            Ok(StatementCompletion::Affected(count)) => *count,
            _ => 0,
        };
        if let Some(collector) = &self.session_index_usage_collector {
            collector
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .report();
        }
        if self.routed_statement_observation_depth == 0 {
            self.mark_planless_statement(result.is_ok());
            self.materialize_brief_binary_plan_if_pending();
            if let Some(guard) = &self.process {
                guard.statement_finished_with_affected_rows(
                    affected_rows,
                    &self.vars.current_db,
                    self.server_status_2_str_static(),
                    self.vars.snapshot_ts(),
                );
            }
        } else if let Some(guard) = &self.process {
            guard.statement_affected_rows(affected_rows);
        }
        let mut error_row = None;
        if let Err(error) = &result {
            // The statement's fold-time diagnostics precede the error row in
            // go's buffer (FORMAT('x', 'y') keeps both coercion warnings
            // beside the 1582); a plan-time failure produced no record set,
            // so this door is the drain they get.
            self.drain_fold_stash();
            let reported = error.clone().to_mysql_error();
            // Go `TiDBContext.ExecuteStmt` files the error `ExecuteStmt`
            // returned with `StmtCtx.AppendError`. A record set's `Next`
            // error comes after that call and is not filed; the context's own
            // sink here may have filed it, so its row goes.
            if reading_rows {
                self.warnings
                    .retain(|w| !(w.code() == reported.code && w.message() == reported.message));
            }
            // 1148 is go's `handleLoadData` refusal: it fires BEFORE any
            // statement context reset, so the buffer keeps the PREVIOUS
            // statement's rows and never gains its own row (oracle-captured),
            // whichever classification the error carries.
            else if reported.code != 1148 {
                // The inner execution may have already filed this exact
                // error row (the SET arm's `handleErr` append through the
                // delegated-account route); go's SHOW WARNINGS carries it
                // once.
                if !self.last_row_is_error(reported.code, &reported.message) {
                    error_row = Some(reported);
                }
            }
        }
        // Go records the summary inside `session.ExecuteStmt`
        // (`ExecStmt.FinishExecuteStmt` -> `SummaryStmt`), before
        // `TiDBContext.ExecuteStmt` files the error with
        // `StmtCtx.AppendError`: its warning count excludes the error row.
        self.finish_statement_observation(result, reading_rows);
        if let Some(reported) = error_row {
            self.append_sql_warning(SqlWarn::from_error(
                WarningLevel::Error,
                reported.code,
                reported.message,
                reported.identity,
            ));
        }
    }
}

#[cfg(test)]
mod session_source_tests {
    use tidb_executor::stmt_ctx_build::ResetContextOfStmt;
    use super::{
        approx_compile_plan_token_cnt, approx_parse_sql_token_cnt, DomainMap,
        NoAvailableDomain, Session,
    };

    // Go pkg/session/tidb_test.go::TestDomapHandleNil.
    #[test]
    fn test_domap_handle_nil() {
        use std::sync::Arc;
        let store = crate::domain::mock_store::MockStoreDomain::create().unwrap();
        let domains = DomainMap::default();
        let unused = || -> Arc<tidb_domain_core::domain::Domain> {
            unreachable!("a nil store opens no domain")
        };
        assert!(matches!(domains.get(None, unused), Err(NoAvailableDomain)));

        let opened = domains
            .get(Some("store-a"), || Arc::clone(store.domain()))
            .unwrap();
        let available = domains.get(None, unused).unwrap();
        assert!(Arc::ptr_eq(&opened, &available));
    }

    // Go pkg/session/session_test.go::TestMemArbitratorSession.
    #[test]
    fn test_mem_arbitrator_session() {
        assert_eq!(
            approx_parse_sql_token_cnt(
                "/*select * from **/SELECT x FROM `t\\`` # abc \nwhere a = 1.23 and b = 'abc\"d\\'e' -- abc \nand c_1_2 in \"abc'd\\\"e\" # (1,2,3)\n"
            ),
            15
        );
        assert_eq!(approx_parse_sql_token_cnt("select @@version @a"), 0);
        assert_eq!(approx_parse_sql_token_cnt("set @a=1"), 0);
        assert_eq!(approx_parse_sql_token_cnt("desc analyze table t"), 0);
        assert_eq!(approx_parse_sql_token_cnt("analyze table t"), 0);
        assert_eq!(
            approx_parse_sql_token_cnt("/*select * from **/explain show warnings"),
            0
        );
        assert_eq!(
            approx_parse_sql_token_cnt("/*select * from **/desc show columns from t"),
            0
        );
        assert_eq!(approx_parse_sql_token_cnt("insert into t values 1"), 5);
        assert_eq!(approx_parse_sql_token_cnt("update t set a=1"), 5);
        assert_eq!(approx_parse_sql_token_cnt("delete from t where a=1"), 6);
        assert_eq!(approx_parse_sql_token_cnt("replace into t values 1"), 5);
        assert_eq!(
            approx_parse_sql_token_cnt("prepare stmt1 from 'select * from t where a=? and b=?'"),
            0
        );
        assert_eq!(
            approx_parse_sql_token_cnt("execute stmt1 using @a,@b,@c"),
            0
        );
        let normalized = "select * from `a_1`.`b_2` where c1 = ? and c2 = ?";
        assert_eq!(approx_parse_sql_token_cnt(normalized), 10);
        assert_eq!(approx_compile_plan_token_cnt(normalized, true), 9);
        assert_eq!(
            approx_compile_plan_token_cnt("select @@version @a", true),
            0
        );
        assert_eq!(
            approx_compile_plan_token_cnt("select @@version @a", false),
            3
        );

        struct Recorder;
        impl tidb_memory::RecordMemState for Recorder {
            fn load(&self) -> Result<Option<tidb_memory::RuntimeMemStateV1>, String> {
                Ok(None)
            }
            fn store(&self, _: &tidb_memory::RuntimeMemStateV1) -> Result<(), String> {
                Ok(())
            }
        }
        let mut session = Session::new();
        session
            .run("CREATE TABLE t (id BIGINT PRIMARY KEY)")
            .unwrap();
        session.run("INSERT INTO t VALUES (1)").unwrap();
        // Exercise key selection without starting a process-wide quota worker.
        session
            .run("SET tidb_mem_arbitrator_wait_averse='nolimit'")
            .unwrap();
        let arbitrator = tidb_memory::MemArbitrator::new(1024, 4, 3, 0, Box::new(Recorder));
        arbitrator.set_work_mode(tidb_memory::ArbitratorWorkMode::Standard);
        session.set_mem_arbitrator(arbitrator.clone());
        for sql in [
            "SELECT id FROM t WHERE id IN (1, 2)",
            "SELECT /* comment */ id AS n FROM t WHERE id = 1",
        ] {
            session.run(sql).unwrap();
            assert_eq!(
                session.current_sql_digest_key,
                tidb_parser::normalize_digest(sql).0
            );
        }
        // An EXECUTE's key is its prepared statement's digest.
        let sql = "SELECT id FROM t WHERE id = ?";
        session.run(&format!("PREPARE s FROM '{sql}'")).unwrap();
        session.run("SET @id = 1").unwrap();
        session.run("SELECT 7").unwrap();
        session.run("EXECUTE s USING @id").unwrap();
        assert_eq!(
            session.current_sql_digest_key,
            tidb_parser::normalize_digest(sql).0
        );
        arbitrator.set_work_mode(tidb_memory::ArbitratorWorkMode::Disable);
        session.run("SELECT 2").unwrap();
        assert!(session.current_sql_digest_key.is_empty());
    }

    #[test]
    fn statement_index_usage_collector_is_session_owned_and_flushed_on_close() {
        let global = tidb_stats_handle_usage_indexusage::Collector::new();
        global.start_worker();
        let mut session = Session::new();
        session.set_session_index_usage_collector(global.spawn_session_collector());

        let context = session.statement_context(false);
        context
            .index_usage_collector()
            .expect("positive stats updating installs a statement collector")
            .update(
                41,
                7,
                tidb_stats_handle_usage_indexusage::new_sample(0, 2, 3, 10),
            );
        drop(context);
        drop(session);

        // The session's close flush only enqueues the delta (Go
        // `SendDeltaSync`); the global worker merges it on its own thread.
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        let mut sample = global.get_index_usage(41, 7);
        while sample.query_total == 0 && std::time::Instant::now() < deadline {
            tidb_goruntime::proc::sleep(std::time::Duration::from_millis(1));
            sample = global.get_index_usage(41, 7);
        }
        assert_eq!(sample.query_total, 1);
        assert_eq!(sample.kv_req_total, 2);
        assert_eq!(sample.row_access_total, 3);
        global.close();
    }
}

mod tests_stored_state_service;
pub mod mysql_bootstrap;
pub mod upgrade_def;
pub mod upgrade_run;
pub mod sync_upgrade;
pub mod bootstrap_publish;
pub mod starter_bootstrap_file;
pub mod ddl_session_pool;
pub mod cluster_sysvar_writer;
use tidb_variable::sysvar;




impl tidb_executor::sessionctx::SessionContext for Session {
    fn session_vars(&self) -> &SessionVars {
        &self.vars
    }

    fn session_vars_mut(&mut self) -> &mut SessionVars {
        &mut self.vars
    }

    fn privilege_manager(&self) -> &dyn tidb_executor::sessionctx::PrivilegeManager {
        self
    }

    fn privilege_checks_bypassed(&self) -> bool {
        self.privilege_bypassed
    }

    fn has_privilege_registry(&self) -> bool {
        self.privileges.is_some()
    }

    fn user_vars(&self) -> &tidb_variable::user_vars::UserVars {
        &self.user_vars
    }

    fn append_sql_warning(&mut self, warning: tidb_context::SqlWarn) {
        Session::append_sql_warning(self, warning);
    }

    fn in_txn(&self) -> bool {
        self.in_transaction()
    }

    fn txn_is_staleness(&self) -> bool {
        self.is_staleness_txn()
    }

    fn set_system_var(&mut self, name: &str, value: String) -> Result<(), DriverError> {
        self.set_session_sys_var(name, value)
    }

    fn set_global_sys_var(&mut self, name: &str, value: String) -> Result<(), DriverError> {
        self.set_node_wide_sys_var(name, value, true)
    }

    fn set_instance_sys_var(&mut self, name: &str, value: String) -> Result<(), DriverError> {
        self.set_node_wide_sys_var(name, value, false)
    }

    fn init_dist_task_meta_with_service_scope(&mut self) -> Result<(), DriverError> {
        // SetInstanceSysVar has already updated vardef.ServiceScope in the sysvar hook.
        // Read it here so InitMetaSession uses the latest canonical (case-insensitive) value.
        let service_scope = tidb_vardef::service_scope();
        // Go `disttaskutil.GenerateSubtaskExecID(ctx, dom.DDL().GetID())`:
        // the DDL ID is the uuid the node's server info publishes.
        let server_id = self
            .server_info_syncer
            .as_ref()
            .map(|syncer| {
                let ddl_id = syncer.get_local_server_info().static_info.id;
                tidb_util_disttask::generate_subtask_exec_id(syncer, &ddl_id)
            })
            .unwrap_or_default();
        let storage_err = |err: tidb_dxf_storage::StorageError| match err {
            tidb_dxf_storage::StorageError::Terror(err) => DriverError::from(err),
            err => DriverError::from(tidb_terror::MysqlError::unknown(err.to_string())),
        };
        let task_mgr = tidb_dxf_storage::get_task_manager().map_err(storage_err)?;
        // Go passes the SET statement's ctx; this tier's statements carry no
        // Go context, so nothing cancels it.
        let ctx = tidb_gocontext::Context::background();
        task_mgr
            .with_new_session(&mut |se| tidb_dxf_storage::TaskManager::init_meta_session(&ctx, se, &server_id, &service_scope))
            .map_err(storage_err)
    }

    fn load_snapshot_info_schema_if_needed(
        &mut self,
        old_ts: u64,
        is_txn_read_ts: bool,
    ) -> Result<(), DriverError> {
        self.load_snapshot_schema_after_set(old_ts, is_txn_read_ts)
    }
}

impl tidb_planner::plan_builder::stmt_build::SessionPlanContext for Session {
    fn snapshot_ts(&self) -> u64 { self.vars.snapshot_ts() }

    fn keyspace_name(&self) -> String { self.keyspace_context().name().to_owned() }

    fn resource_control_strict_mode(&self) -> bool {
        self.vars.vardef().enable_resource_control_strict_mode().load(std::sync::atomic::Ordering::SeqCst)
    }

    fn refresh_snapshot_info_schema(
        &self,
        ts: u64,
    ) -> Result<tidb_infoschema::SessionExtendedInfoSchema, tidb_planner_core_base::PlanError> {
        self.refresh_snapshot_info_schema_at(ts).map_err(|error| tidb_planner_core_base::PlanError::from(error.to_mysql_error()))
    }

    fn request_dynamic_verification(&self, privilege: &str, with_grant: bool) -> bool {
        self.has_dynamic_privilege(privilege, with_grant)
    }

    fn request_dynamic_verification_with_user(
        &self,
        privilege: &str,
        _with_grant: bool,
        user: &str,
        host: &str,
    ) -> bool {
        self.target_has_dynamic_privilege(user, host, privilege)
    }

    fn login_user(&self) -> Option<String> {
        self.vars.user.as_deref().map(|user| user.username.clone())
    }

    fn user_identity(&self) -> Option<(String, String)> {
        self.current_identity()
            .map(|(user, host)| (user.to_owned(), host.to_owned()))
    }

    fn process_info(&self, connection_id: u64) -> Option<(String, String)> {
        let row = self.process.as_ref().and_then(|guard| {
            guard
                .registry()
                .snapshot()
                .into_iter()
                .find(|row| row.id == connection_id)
        })?;
        // The front end stores the display address (Go Host + Port); the
        // account match needs the presented host without its port.
        let host = row
            .host
            .rsplit_once(':')
            .filter(|(host, port)| {
                port.parse::<u16>().is_ok()
                    && (!host.contains(':') || (host.starts_with('[') && host.ends_with(']')))
            })
            .map_or(row.host.as_str(), |(host, _)| {
                host.trim_start_matches('[').trim_end_matches(']')
            })
            .to_owned();
        Some((row.user, host))
    }

    fn analyze_plan_vars(&self) -> tidb_planner::plan_builder::analyze::AnalyzePlanVars {
        use tidb_vardef::tidb_vars;
        let vars = &self.vars;
        let system = |name: &str| vars.system_value(name).ok();
        tidb_planner::plan_builder::analyze::AnalyzePlanVars {
            analyze_version: system(tidb_vars::TIDB_ANALYZE_VERSION)
                .and_then(|value| value.parse().ok())
                .unwrap_or(2),
            dynamic_prune: vars.is_dynamic_partition_prune_enabled(),
            enable_ddl_analyze_exec_opt: vars.enable_ddl_analyze_exec_opt,
            analyze_skip_column_types: system(tidb_vars::TIDB_ANALYZE_SKIP_COLUMN_TYPES)
                .map(|value| tidb_variable::varsutil::parse_analyze_skip_column_types(&value))
                .unwrap_or_default(),
            // Go `vardef.PersistAnalyzeOptions` / `vardef.AnalyzeColumnOptions`:
            // the session's keyspace's, set by the global variables' hooks.
            persist_analyze_options: vars.vardef().persist_analyze_options().load(std::sync::atomic::Ordering::SeqCst),
            default_num_buckets: vars.vardef().analyze_default_num_buckets().load(std::sync::atomic::Ordering::SeqCst),
            default_num_topn: vars.vardef().analyze_default_num_top_n().load(std::sync::atomic::Ordering::SeqCst),
            analyze_sampled_ndv_threshold: vars
                .vardef()
                .analyze_sampled_ndv_threshold()
                .load(std::sync::atomic::Ordering::SeqCst),
            analyze_column_options: {
                let value = vars
                    .vardef()
                    .analyze_column_options()
                    .read()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .clone();
                if value.is_empty() {
                    tidb_vardef::defaults::DEF_TIDB_ANALYZE_COLUMN_OPTIONS.to_owned()
                } else {
                    value
                }
            },
        }
    }

    fn exec_restricted_sql(
        &self,
        sql: &str,
        args: &[tidb_sqlescape::SqlArg],
    ) -> Result<Vec<Vec<tidb_datatype::Datum>>, tidb_planner_core_base::PlanError> {
        // Go `kv.InternalTxnStatsForegroundPriority`.
        tidb_executor::memtable_reader::exec_restricted_sql_over(
            &tidb_gocontext::Context::background(),
            self.restricted_sql_executor().as_deref(),
            "StatsForegroundPriority",
            sql,
            args,
        )
        .map_err(|error| tidb_planner_core_base::PlanError::from(error.to_mysql_error()))
    }

    fn get_predicate_columns(&self, table: &tidb_model::TableInfo) -> Result<Vec<i64>, tidb_planner_core_base::PlanError> {
        let Some(services) = self.domain_services() else {
            return Ok(Vec::new());
        };
        services
            .analyze_plan
            .get_predicate_columns(table)
            .map_err(|error| tidb_planner_core_base::PlanError::from(error.to_mysql_error()))
    }

    fn analyze_version_matches(&self, physical_id: i64, table: &tidb_model::TableInfo, version: i64) -> bool {
        self.domain_services()
            .is_none_or(|services| services.analyze_plan.analyze_version_matches(physical_id, table, version))
    }

    fn analyze_version_matches_for_table(&self, table: &tidb_model::TableInfo, version: i64) -> bool {
        // Go `statsAnalyze.AnalyzeVersionMatchesForTable`: the global stats,
        // then each partition's.
        if !self.analyze_version_matches(table.id, table, version) {
            return false;
        }
        let Some(pi) = table.get_partition_info() else {
            return true;
        };
        let definitions = pi.read().definitions.snapshot();
        definitions
            .iter()
            .all(|def| self.analyze_version_matches(def.id, table, version))
    }

    fn is_auto_analyze_process(&self, connection_id: u64) -> bool {
        // Go `sm != nil && handleutil.GlobalAutoAnalyzeProcessList.Contains(id)`:
        // the session manager is the process registry this session sits in.
        self.process.is_some()
            && tidb_stats_handle_util::GLOBAL_AUTO_ANALYZE_PROCESS_LIST.contains(connection_id)
    }
}

impl tidb_executor::sessionctx::PrivilegeManager for Session {
    fn db_is_visible(&self, database: &str) -> bool {
        self.database_is_visible(database)
    }

    fn request_dynamic_verification(&self, privilege: &str, grantable: bool) -> bool {
        self.has_dynamic_privilege(privilege, grantable)
    }

    fn request_verification(
        &self,
        database: &str,
        table: &str,
        privilege: tidb_mysql::privilege::PrivilegeType,
    ) -> bool {
        // The registry's masks are Go's `mysql.PrivilegeType` bits.
        self.has_any_scoped_privilege(database, table, privilege.0)
    }

    fn get_all_roles(&self, user: &str, host: &str) -> Vec<(String, String)> {
        self.privileges.as_ref().map_or_else(Vec::new, |registry| {
            registry.granted_roles(&(user.to_owned(), host.to_owned()))
        })
    }

    /// Go `UserPrivileges.GetDefaultRoles`, which loads the user first
    /// (`ensureActiveUser`).
    fn get_default_roles(&self, user: &str, host: &str) -> Vec<(String, String)> {
        self.privileges.as_ref().map_or_else(Vec::new, |registry| {
            registry.log_ensure_active_user(user);
            registry.default_roles(&(user.to_owned(), host.to_owned()))
        })
    }

    /// Go `checker.FindEdge` reads the privilege cache: a role edge written
    /// into `mysql.role_edges` directly counts only after FLUSH PRIVILEGES.
    fn find_edge(&self, role: &(String, String), user: &(String, String)) -> bool {
        self.privileges.as_ref()
            .is_some_and(|cache| cache.find_role(user, role))
    }
}


mod extension;
mod session_traceevent;

pub mod extensionimpl;

/// Go `executor.TestSetConfigServerInfoKey`'s value: the servers `SET
/// CONFIG` reads instead of `infoschema.GetClusterServerInfo`.
pub type TestSetConfigServerInfo =
    Arc<dyn Fn() -> Result<Vec<tidb_domain::cluster_topology::ClusterServer>, String> + Send + Sync>;

/// Go `executor.TestSetConfigHTTPHandlerKey`'s value: the handler `SET
/// CONFIG` posts each node's request to (`url`, body) -> (status code,
/// status text, response body).
pub type TestSetConfigHttpHandler =
    Arc<dyn Fn(&str, String) -> Result<(u16, String, String), String> + Send + Sync>;

// Go's test binary links `planner/core`, whose `init` sets `expression.BuildSimpleExpr`.
#[cfg(test)]
tidb_planner_init::link!();

/// Go `session.PrepareTSFuture`'s session half for one statement: the session
/// facts Go `usePipelinedDmlOrWarn` reads, taken as the statement's context is
/// built (after its `SET_VAR` hints), and its tables read when the
/// transaction prepares.
struct PipelinedDmlDecision {
    bulk_dml_enabled: bool,
    config: tidb_variable::session_vars::PipelinedDmlConfig,
    read_only: bool,
    in_dml_stmt: bool,
    batch_dml: bool,
    internal: bool,
    in_txn: bool,
    autocommit: bool,
    /// The running statement's phases, which hold its tables; weak, so a
    /// decision kept for the next statement keeps no statement's phases.
    phases: Option<std::sync::Weak<tidb_goruntime::sync::Mutex<tidb_executor::exec_stmt_observation::StatementPhases>>>,
}

impl std::fmt::Debug for PipelinedDmlDecision {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PipelinedDmlDecision")
            .field("bulk_dml_enabled", &self.bulk_dml_enabled)
            .finish_non_exhaustive()
    }
}

impl tidb_sessionctx::SessionTxnFuture for PipelinedDmlDecision {
    fn bulk_dml_enabled(&self) -> bool {
        self.bulk_dml_enabled
    }

    /// Go `usePipelinedDmlOrWarn`.
    fn use_pipelined_dml_or_warn(
        &self,
        ctx: &tidb_sessionctx::StmtContext,
        is: &dyn std::any::Any,
    ) -> Option<tikv_client::PipelinedTxnOptions> {
        let warn = |message: &str| ctx.append_warning_parts(tidb_errno::errcode::ErrUnknown, message);
        if !self.bulk_dml_enabled || self.read_only {
            return None;
        }
        // The Starter deploy mode schedules background workloads on separate
        // worker instances that do not support the pipelined protocol, so
        // fall back to the standard path there.
        if tidb_config_deploymode::is_starter() {
            warn("Pipelined DML is not supported in this deployment. Fallback to standard mode");
            return None;
        }
        if !tidb_vardef::is_mdl_enabled(tidb_config_kerneltype::is_next_gen()) {
            warn("Pipelined DML can not be used without Metadata Lock. Fallback to standard mode");
            return None;
        }
        if self.batch_dml {
            warn("Pipelined DML can not be used with the deprecated Batch DML. Fallback to standard mode");
            return None;
        }
        if !self.in_dml_stmt {
            warn("Pipelined DML can only be used for auto-commit INSERT, REPLACE, UPDATE or DELETE. Fallback to standard mode");
            return None;
        }
        if self.internal {
            warn("Pipelined DML can not be used for internal SQL. Fallback to standard mode");
            return None;
        }
        if self.in_txn {
            warn("Pipelined DML can not be used in transaction. Fallback to standard mode");
            return None;
        }
        if !self.autocommit {
            warn("Pipelined DML can only be used in autocommit mode. Fallback to standard mode");
            return None;
        }
        if ctx.constraint_check_in_place() {
            // we enforce that pipelined DML must lazily check key.
            warn("Pipelined DML can not be used when tidb_constraint_check_in_place=ON. Fallback to standard mode");
            return None;
        }
        let Some(is) = is.downcast_ref::<SessionExtendedInfoSchema>() else {
            warn("Pipelined DML failed to get latest InfoSchema. Fallback to standard mode");
            return None;
        };
        let tables = self.phases.as_ref().and_then(std::sync::Weak::upgrade).map(|phases| {
            phases.lock().unwrap_or_else(std::sync::PoisonError::into_inner).tables.clone()
        });
        for table in tables.unwrap_or_default() {
            // get table schema from current infoschema
            let info = match is.table_in(&table.db, &table.table) {
                Some(tidb_infoschema::TableEntry::Kv(kv)) => kv.meta(),
                Some(tidb_infoschema::TableEntry::View(_)) => {
                    warn("Pipelined DML can not be used on view. Fallback to standard mode");
                    return None;
                }
                Some(tidb_infoschema::TableEntry::Sequence(_)) => {
                    warn("Pipelined DML can not be used on sequence. Fallback to standard mode");
                    return None;
                }
                None => {
                    warn("Pipelined DML failed to get table schema. Fallback to standard mode");
                    return None;
                }
            };
            let info = info.read();
            if ctx.foreign_key_checks()
                && (!info.foreign_keys.is_empty() || !is.get_table_referred_foreign_keys(&table.db, &table.table).is_empty())
            {
                warn("Pipelined DML can not be used on table with foreign keys when foreign_key_checks = ON. Fallback to standard mode");
                return None;
            }
            if info.temp_table_type != tidb_model::table::TempTableType::NONE {
                warn("Pipelined DML can not be used on temporary tables. Fallback to standard mode");
                return None;
            }
            if info.table_cache_status_type != tidb_model::table::TableCacheStatusType::DISABLE {
                warn("Pipelined DML can not be used on cached tables. Fallback to standard mode");
                return None;
            }
        }
        // tidb_dml_type=bulk will invalidate the config pessimistic-auto-commit.
        // The behavior is as if the config is set to false. But we generate a warning for it.
        if tidb_config::config_tree::config::get_global_config().pessimistic_txn.pessimistic_auto_commit.load() {
            warn("pessimistic-auto-commit config is ignored in favor of Pipelined DML");
        }
        Some(tikv_client::tikv::pipelined_txn_options(
            self.config.pipelined_flush_concurrency as usize,
            self.config.pipelined_resolve_lock_concurrency as usize,
            self.config.pipelined_write_throttle_ratio,
        ))
    }
}

impl Session {
    /// Go `PrepareTSFuture` of a `BEGIN`, which activates its transaction at
    /// once (`EnterNewTxnWithBeginStmt`): `usePipelinedDmlOrWarn` over the
    /// `BEGIN` statement, never a DML, warns under `tidb_dml_type = bulk`.
    pub(crate) fn warn_pipelined_dml_at_begin(&mut self) {
        let mut decision = PipelinedDmlDecision::from_session(self);
        decision.read_only = false;
        decision.in_dml_stmt = false;
        decision.phases = None;
        // Go `UsePipelinedDmlOrWarn` returns before any warning when bulk DML
        // is off: no statement context is built for a plain BEGIN.
        if !decision.bulk_dml_enabled {
            return;
        }
        let ctx = tidb_executor::stmt_ctx_build::ResetContextOfStmt::statement_context(self, false);
        if let Ok(catalog) = self.lock_catalog() {
            let _ = tidb_sessionctx::SessionTxnFuture::use_pipelined_dml_or_warn(&decision, &ctx, &*catalog);
        }
        self.drain_eval_warnings(&ctx);
    }

    /// Go `session.PrepareTSFuture`'s session half for the statement about to
    /// run (see [`PipelinedDmlDecision`]).
    /// Go `SetOptionsOnTxnActive` over this session's variables: read again
    /// only when a `SET` moved them (Go reads typed `SessionVars` fields;
    /// the variable table here is text).
    pub(crate) fn txn_options_from_vars(&self) -> tidb_store_driver_txn::session_commit_protocol::SessionTransactionOptions {
        let generation = self.vars.generation();
        let restricted = self.vars.restricted_sql;
        let mut cached = self.statement_handles.txn_options_from_vars.borrow_mut();
        if let Some((kept_generation, kept_restricted, options)) = cached.as_ref() {
            if *kept_generation == generation && *kept_restricted == restricted {
                let mut options = options.clone();
                // Go `SetTxnOption`'s request source: the session sets its
                // type per statement, outside the variable table.
                options.request_source = Some(tidb_kv::RequestSource {
                    internal: restricted,
                    source_type: self.vars.request_source_type.clone(),
                    explicit_source_type: self.vars.explicit_request_source_type().to_owned(),
                });
                options.write_level.disk_full_opt = self.vars.disk_full_opt;
                return options;
            }
        }
        let options = tidb_domain_core::session_transaction::set_options_on_txn_active(&self.vars);
        *cached = Some((generation, restricted, options.clone()));
        options
    }

    pub(crate) fn pipelined_dml_decision(&self) -> Arc<dyn tidb_sessionctx::SessionTxnFuture> {
        let decision = PipelinedDmlDecision::from_session(self);
        let mut cached = self.statement_handles.pipelined_dml_decision.borrow_mut();
        // Go decides over the session itself: the previous statement's
        // decision is written over in place once nothing else holds it.
        if let Some(kept) = cached.as_mut() {
            if let Some(slot) = Arc::get_mut(kept) {
                *slot = decision;
                return Arc::clone(kept) as Arc<dyn tidb_sessionctx::SessionTxnFuture>;
            }
        }
        if let Some(kept) = cached.as_ref().filter(|kept| kept.same_facts(&decision)) {
            return Arc::clone(kept) as Arc<dyn tidb_sessionctx::SessionTxnFuture>;
        }
        let decision = Arc::new(decision);
        *cached = Some(Arc::clone(&decision));
        decision
    }
}

impl StatementHandles {
    /// The kept decision lets go of the ended statement's phases: even a weak
    /// reference keeps the next statement from resetting them in place.
    pub(crate) fn release_decision_phases(&mut self) {
        let slot = self.pipelined_dml_decision.get_mut();
        match slot.as_mut().map(Arc::get_mut) {
            Some(Some(decision)) => decision.phases = None,
            Some(None) => *slot = None,
            None => {}
        }
    }
}

impl PipelinedDmlDecision {
    fn same_facts(&self, other: &Self) -> bool {
        self.bulk_dml_enabled == other.bulk_dml_enabled
            && self.config == other.config
            && self.read_only == other.read_only
            && self.in_dml_stmt == other.in_dml_stmt
            && self.batch_dml == other.batch_dml
            && self.internal == other.internal
            && self.in_txn == other.in_txn
            && self.autocommit == other.autocommit
            && match (&self.phases, &other.phases) {
                (Some(a), Some(b)) => std::sync::Weak::ptr_eq(a, b),
                (None, None) => true,
                _ => false,
            }
    }

    fn from_session(session: &Session) -> Self {
        let this = session;
        let (batch_commit, batch_delete, dml_batch_size) =
            tidb_executor::stmt_ctx_build::ResetContextOfStmt::statement_var_snapshot(this).batch_dml_vars();
        PipelinedDmlDecision {
            bulk_dml_enabled: this.vars.bulk_dml_enabled(),
            config: this.vars.pipelined_dml_config(),
            read_only: this.statement_read_only,
            in_dml_stmt: this.statement_kind == StatementKind::Dml,
            batch_dml: (batch_commit || this.vars.batch_insert() || batch_delete)
                && dml_batch_size > 0
                && tidb_vardef::ENABLE_BATCH_DML.load(std::sync::atomic::Ordering::SeqCst),
            internal: this.vars.restricted_sql,
            in_txn: this.in_transaction(),
            autocommit: this.is_autocommit(),
            phases: this.statement_observation.as_ref().map(|observation| Arc::downgrade(&observation.phases)),
        }
    }
}

/// Session-lifetime values every statement context takes, and the context's
/// callbacks over them, built once rather than per statement (Go's
/// `StmtCtx` reaches them through the session).
pub(crate) struct StatementHandles {
    /// The last few statement texts digested (a text statement's
    /// normalized form and digest, a pure function of the text): BEGIN and
    /// COMMIT repeat on every transaction.
    recent_digests: std::cell::RefCell<RecentDigests>,
    /// The table IDs the session's statements named for MDL, valid while
    /// the catalog image they were resolved in is unchanged.
    pub(crate) mdl_name_ids: std::cell::RefCell<MdlNameIds>,
    /// Go `SessionVars.GetRelatedTableForReadOnly`, for the activation.
    pub(crate) related_table_for_read_only: Arc<lazy_transaction::RelatedTableForReadOnly>,
    /// The tables the bodies of recently read views name.
    pub(crate) view_tables: std::cell::RefCell<ViewTables>,
    /// The resource group and goroutine priority the statement last
    /// published (`publish_statement_resource_group`): its second
    /// publication, after its hints, is skipped when neither changed.
    published_resource_group: std::cell::RefCell<(String, tidb_goruntime::proc::Priority)>,
    /// The query counter of the last statement's resource group.
    resource_group_queries: std::cell::RefCell<Option<(String, tikv_client::metrics::ShardedCounter)>>,
    /// Whether the last observed statement failed in Go's `Compile`, before
    /// `ExecStmt.Exec` sets `StmtCtx.StmtType`.
    compile_failed: bool,
    /// The running statement ends its transaction by rolling it back, as Go
    /// `autoCommitAfterStmt` does for a materialized view refresh.
    ends_by_rollback: bool,
    /// Go `SessionVars.DurationCompile` of the running statement, whose
    /// compile may end before its observation begins.
    duration_compile: std::time::Duration,
    /// Go `StmtCtx.GetExtraWarnings`: what only the statement's slow-log
    /// entry reports.
    extra_warnings: Vec<SqlWarn>,
    /// The compile of the statement about to run is already in Go's
    /// `SessionExecuteCompileDuration`.
    compile_observed: bool,
    /// Go `Preprocess` finished: a later error is the plan's or the run's.
    preprocessed: bool,
    /// Go `SetOptionsOnTxnActive`'s values read off the session variables,
    /// kept for the variable-table generation (and restricted flag) they
    /// were read at.
    txn_options_from_vars: std::cell::RefCell<Option<(u64, bool, tidb_store_driver_txn::session_commit_protocol::SessionTransactionOptions)>>,
    /// The last statement's [`PipelinedDmlDecision`], which the next one
    /// with the same facts shares.
    pipelined_dml_decision: std::cell::RefCell<Option<Arc<PipelinedDmlDecision>>>,
    /// Go `vars.KVVars.Killed` / `KillSignalHandler = &vars.SQLKiller`,
    /// set once for the session's killer.
    pub(crate) kv_kill_signal: std::cell::RefCell<Option<tidb_store_driver_txn::session_commit_protocol::KvKillSignal>>,
    /// Go `SessionVars.KVVars`, kept for the variable-table generation it was
    /// last read at.
    kv_vars: std::cell::RefCell<Option<(u64, tidb_kv::KvVars)>>,
    /// The last statement's sequence snapshot, which the next one over the
    /// same catalog image reuses (Go reads the session's infoschema in
    /// place).
    pub(crate) sequence_snapshot_cache: std::cell::RefCell<Option<std::sync::Arc<tidb_infoschema::SequenceSnapshot>>>,
    /// The domain's runaway manager, which the domain starts once and never
    /// replaces: each statement's runaway deriver takes it from here, not by
    /// upgrading the domain (a count every session writes).
    /// The node's runaway manager behind this session's own handle: each
    /// statement's deriver counts on the session's line, not the node's.
    pub(crate) runaway_manager: std::cell::OnceCell<std::sync::Arc<dyn tidb_kv::RunawayCheckerDeriver>>,
    /// Go `dom.DDL().OwnerManager()`, which `ADMIN SHOW DDL` and a reader
    /// sent to the DDL owner ask for the owner (`getDDLOwner`).
    ddl_owner_manager: Option<std::sync::Arc<dyn tidb_owner::Manager>>,
    /// Go `IsDDLOwner` over [`Self::ddl_owner_manager`]: a session with no
    /// owner manager runs its node's DDL itself, as Go's mock store's one
    /// node is the owner.
    ddl_owner_info: std::sync::Arc<dyn Fn() -> bool + Send + Sync>,
    /// Go `StmtCtx.RelatedTableIDs`: the tables, views and sequences the
    /// statement's planner resolved; a statement starts with none.
    pub(crate) stmt_related_table_ids: std::sync::Arc<tidb_goruntime::sync::Mutex<std::collections::BTreeSet<i64>>>,
    /// The recorder into [`Self::stmt_related_table_ids`].
    related_table_ids_recorder: tidb_variable::MdlRelatedTableRecorder,
    /// What a statement evicted and nothing reads again (the process row's
    /// plan and runtime stats from two statements back, a finished
    /// statement's own plan and runtime statistics), released once its
    /// response is flushed ([`Session::release_deferred_drops`]): Go's
    /// collector frees them off the request path, and freeing them here as
    /// the next statement starts cost ~3 us of its latency.
    deferred_plans: tidb_stmtctx::process_plan::EvictedPlans,
    /// The statement taggers last published to the KV context, before and
    /// after planning: the next statement with the same digest reuses one.
    /// [`Session::statement_goroutine_priority`]'s answer for a schema
    /// version and resource group.
    pub(crate) goroutine_priority: std::cell::RefCell<Option<(i64, String, tidb_goruntime::proc::Priority)>>,
    /// The last few statements' taggers, by plan kind: a transaction's
    /// statements alternate digests, so one slot would miss every time.
    pub(crate) statement_taggers: std::cell::RefCell<
        [Vec<(u64, Arc<crate::observation::SessionStatementTagger>, tidb_kv::StatementResourceGroupTagger)>; 2],
    >,
    /// The last statement's observation hooks, reset in place for the next
    /// statement once nothing holds them ([`Session::statement_hooks`]).
    pub(crate) statement_hooks: std::cell::RefCell<Option<Arc<crate::observation::SessionStatementHooks>>>,
    /// The statement contexts' callbacks over session-lifetime cells, built
    /// on a statement's first use and dropped when the session replaces an
    /// input: Go's statement reaches the same cells through the session, so
    /// one callback serves every statement.
    pub(crate) builtin_function_usage_inc: std::sync::OnceLock<std::sync::Arc<dyn Fn(&'static str) + Send + Sync>>,
    pub(crate) column_stats_usage: std::sync::OnceLock<Option<tidb_sessionctx::ColStatsUsageUpdater>>,
    pub(crate) tiflash_cluster: std::sync::OnceLock<Option<std::sync::Arc<dyn tidb_sessionctx::TiFlashClusterInfo>>>,
    /// The current database's name as the statement contexts share it.
    pub(crate) current_db: std::cell::RefCell<Option<std::sync::Arc<str>>>,
    /// The variable-table generation and inspection cache the restricted SQL
    /// issuer last copied ([`Session::restricted_sql_issuer`]).
    pub(crate) restricted_sql_issuer_refreshed: std::cell::Cell<Option<(u64, usize)>>,
    /// A cached DML plan's preprocessing, staged for the execution about to
    /// enter the compile funnel ([`Session::stage_cached_dml_preprocess`]);
    /// taken there or cleared.
    pub(crate) staged_preprocess: Option<StagedPreprocess>,
    /// The binding whose hints the EXECUTE about to enter the compile funnel
    /// carries, and the statement with its own
    /// ([`Session::hand_over_prepared_binding`]); taken there.
    pub(crate) prepared_binding: Option<Box<(tidb_planner::optimize::SqlBinding, Stmt)>>,
    /// The last statement's per-statement state, which the next statement
    /// resets in place where nothing else holds it.
    pub(crate) spent_observation: Option<SpentObservation>,
    /// The metadata-lock recorder of the last statement that locks, with its
    /// mode and the identities of what it records into.
    pub(crate) mdl_recorder:
        std::cell::RefCell<Option<(MdlStatementLocks, [usize; 6], tidb_variable::MdlRelatedTableRecorder)>>,
    /// [`Session::schema_read_only_activation`], with the handles it was built from.
    pub(crate) schema_read_only_activation: std::cell::RefCell<Option<([usize; 3], tidb_sessionctx::SchemaReadOnlyActivation)>>,
    /// The statement contexts' shared session handles, with the identities
    /// of the session handles they were built from.
    pub(crate) session_handles:
        std::cell::RefCell<Option<([usize; 29], std::sync::Arc<tidb_sessionctx::StmtSessionHandles>)>>,
    /// The statement chunk pool composed over the session's `chunk_alloc` (Go
    /// `SetAlloc`'s), kept across statements with its hook re-armed, keyed by
    /// the allocator it wraps.
    pub(crate) statement_chunk_pool_allocator: std::cell::RefCell<Option<(usize, std::sync::Arc<tidb_chunk::alloc::ReuseHookAllocator>)>>,
}

/// [`StatementHandles::mdl_name_ids`]: `(database, table) -> Go
/// GetRelatedTableForMDL id` under one catalog image
/// (`SessionExtendedInfoSchema::name_lookup_key`).
#[derive(Default)]
pub(crate) struct MdlNameIds {
    key: Option<(tidb_infoschema::CatalogImage, usize, usize)>,
    entries: Vec<(Box<str>, Box<str>, MdlName)>,
    /// The databases' read-only states; `None` for one the image lacks.
    read_only: Vec<(Box<str>, Option<bool>)>,
}

/// What a table name a statement writes stands for.
#[derive(Clone, Copy)]
pub(crate) struct MdlName {
    /// `SessionExtendedInfoSchema::related_table_id_for_mdl`; `Some(None)`
    /// for a LOCAL temporary table too, which Go neither attaches nor locks.
    pub(crate) related: Option<Option<i64>>,
    pub(crate) is_view: bool,
}

/// [`StatementHandles::view_tables`]: a view body's text and the tables it
/// names, as its parse under one parser configuration gave them.
#[derive(Default)]
pub(crate) struct ViewTables {
    config: Option<tidb_parser::ParserConfig>,
    entries: Vec<(Box<str>, Arc<[(String, String)]>)>,
}

impl ViewTables {
    /// The `(database, table)` names in the view body `select_sql`. A body
    /// that does not parse names none: the planner reports its error.
    pub(crate) fn names(&mut self, select_sql: &str, config: tidb_parser::ParserConfig) -> Arc<[(String, String)]> {
        if self.config != Some(config) || self.entries.len() >= 64 {
            self.config = Some(config);
            self.entries.clear();
        }
        if let Some((_, names)) = self.entries.iter().find(|(kept, _)| **kept == *select_sql) {
            return Arc::clone(names);
        }
        let names: Arc<[(String, String)]> = tidb_parser::parse_with_config_and_connection(select_sql, config, "", "")
            .map(|body| {
                tidb_planner::preprocess::resolve_ctx_table_names(&body)
                    .iter()
                    // Go stores every table of a view with its database.
                    .filter_map(|name| match &**name {
                        [database, table] => Some((database.to_string(), table.to_string())),
                        _ => None,
                    })
                    .collect()
            })
            .unwrap_or_default();
        self.entries.push((select_sql.into(), Arc::clone(&names)));
        names
    }
}

impl MdlNameIds {
    /// `catalog.related_table_id_for_mdl(database, table)`, resolved once
    /// per name while `catalog` is the image the kept answers came from.
    pub(crate) fn resolve(
        &mut self,
        catalog: &tidb_infoschema::SessionExtendedInfoSchema,
        database: &str,
        table: &str,
    ) -> Option<Option<i64>> {
        self.resolve_name(catalog, database, table).related
    }

    /// Forgets the answers another image gave.
    fn follow(&mut self, catalog: &tidb_infoschema::SessionExtendedInfoSchema) {
        if !self.key.as_ref().is_some_and(|key| catalog.has_name_lookup_key(key)) {
            self.key = Some(catalog.name_lookup_key());
            self.entries.clear();
            self.read_only.clear();
        }
    }

    /// Go `is.SchemaByName(db).ReadOnly`, looked up once per name.
    pub(crate) fn schema_read_only(
        &mut self,
        catalog: &tidb_infoschema::SessionExtendedInfoSchema,
        database: &str,
    ) -> Option<bool> {
        self.follow(catalog);
        if let Some((_, known)) = self.read_only.iter().find(|(db, _)| **db == *database) {
            return *known;
        }
        let read_only = catalog.schema_by_name(database).map(|db| db.read().read_only);
        if self.read_only.len() < 16 {
            self.read_only.push((database.into(), read_only));
        }
        read_only
    }

    /// [`Self::resolve`] and whether the name is a view's.
    pub(crate) fn resolve_name(
        &mut self,
        catalog: &tidb_infoschema::SessionExtendedInfoSchema,
        database: &str,
        table: &str,
    ) -> MdlName {
        self.follow(catalog);
        if let Some((_, _, known)) = self.entries.iter().find(|(db, name, _)| **db == *database && **name == *table) {
            return *known;
        }
        let entry = catalog.get_in(database, table);
        let resolved = match entry {
            Some(tidb_infoschema::TableEntry::Kv(table)) if table.temp_table_type() == tidb_model::TempTableType::LOCAL => {
                MdlName { related: Some(None), is_view: false }
            }
            _ => MdlName {
                related: catalog.related_table_id_for_mdl(database, table),
                is_view: matches!(entry, Some(tidb_infoschema::TableEntry::View(_))),
            },
        };
        if self.entries.len() < 16 {
            self.entries.push((database.into(), table.into(), resolved));
        }
        resolved
    }
}

/// [`StatementHandles::recent_digests`]: a few texts with their normalized
/// form and digest, replaced round-robin.
#[derive(Default)]
pub(crate) struct RecentDigests {
    entries: [Option<(Box<str>, Arc<str>, tidb_parser::Digest)>; 4],
    next: usize,
}

impl RecentDigests {
    /// `text`'s normalized form and digest, computed once while it stays
    /// among the recent texts.
    pub(crate) fn digest(&mut self, text: &str) -> (Arc<str>, tidb_parser::Digest) {
        if let Some((_, normalized, digest)) = self.entries.iter().flatten().find(|(kept, _, _)| &**kept == text) {
            return (Arc::clone(normalized), digest.clone());
        }
        let (normalized, digest) = normalize_statement_digest(text);
        let normalized: Arc<str> = normalized.into();
        self.entries[self.next] = Some((text.into(), Arc::clone(&normalized), digest.clone()));
        self.next = (self.next + 1) % self.entries.len();
        (normalized, digest)
    }
}

impl Default for StatementHandles {
    fn default() -> Self {
        let stmt_related_table_ids: std::sync::Arc<tidb_goruntime::sync::Mutex<std::collections::BTreeSet<i64>>> =
            std::sync::Arc::default();
        let ids = std::sync::Arc::clone(&stmt_related_table_ids);
        Self {
            recent_digests: Default::default(),
            mdl_name_ids: Default::default(),
            related_table_for_read_only: Default::default(),
            view_tables: Default::default(),
            published_resource_group: std::cell::RefCell::new((String::new(), tidb_goruntime::proc::Priority::Normal)),
            resource_group_queries: std::cell::RefCell::new(None),
            compile_failed: false,
            ends_by_rollback: false,
            compile_observed: false,
            preprocessed: false,
            txn_options_from_vars: Default::default(),
            pipelined_dml_decision: Default::default(),
            kv_kill_signal: Default::default(),
            kv_vars: Default::default(),
            sequence_snapshot_cache: std::cell::RefCell::new(None),
            runaway_manager: std::cell::OnceCell::new(),
            ddl_owner_manager: None,
            ddl_owner_info: Self::owner_info(None),
            stmt_related_table_ids,
            related_table_ids_recorder: std::sync::Arc::new(move |id| {
                ids.lock().unwrap_or_else(std::sync::PoisonError::into_inner).insert(id);
            }),
            deferred_plans: Default::default(),
            goroutine_priority: Default::default(),
            statement_taggers: Default::default(),
            statement_hooks: Default::default(),
            builtin_function_usage_inc: std::sync::OnceLock::new(),
            column_stats_usage: std::sync::OnceLock::new(),
            tiflash_cluster: std::sync::OnceLock::new(),
            current_db: std::cell::RefCell::new(None),
            schema_read_only_activation: std::cell::RefCell::new(None),
            session_handles: std::cell::RefCell::new(None),
            statement_chunk_pool_allocator: std::cell::RefCell::default(),
            mdl_recorder: std::cell::RefCell::new(None),
            staged_preprocess: None,
            prepared_binding: None,
            spent_observation: None,
            duration_compile: std::time::Duration::ZERO,
            extra_warnings: Vec::new(),
            restricted_sql_issuer_refreshed: std::cell::Cell::new(None),
        }
    }
}

impl StatementHandles {
    fn owner_info(owner: Option<std::sync::Arc<dyn tidb_owner::Manager>>) -> std::sync::Arc<dyn Fn() -> bool + Send + Sync> {
        std::sync::Arc::new(move || owner.as_ref().is_none_or(|owner| owner.is_owner()))
    }

    fn set_ddl_owner_manager(&mut self, owner: std::sync::Arc<dyn tidb_owner::Manager>) {
        self.ddl_owner_info = Self::owner_info(Some(std::sync::Arc::clone(&owner)));
        self.ddl_owner_manager = Some(owner);
    }

    pub(crate) fn ddl_owner_manager(&self) -> Option<&std::sync::Arc<dyn tidb_owner::Manager>> {
        self.ddl_owner_manager.as_ref()
    }

    pub(crate) fn ddl_owner_info(&self) -> std::sync::Arc<dyn Fn() -> bool + Send + Sync> {
        std::sync::Arc::clone(&self.ddl_owner_info)
    }

    pub(crate) fn related_table_ids_recorder(&self) -> tidb_variable::MdlRelatedTableRecorder {
        std::sync::Arc::clone(&self.related_table_ids_recorder)
    }
}


/// The allocations of a finished statement's observation that the next
/// statement reuses ([`StatementHandles::spent_observation`]).
pub(crate) struct SpentObservation {
    pub(crate) phases: std::sync::Arc<tidb_goruntime::sync::Mutex<tidb_executor::exec_stmt_observation::StatementPhases>>,
    pub(crate) cop_stats: std::sync::Arc<tidb_execdetails::exec_details::SyncExecDetails>,
}

/// A statement's preprocessing done before the compile funnel, which takes
/// it instead of walking the statement.
pub(crate) enum StagedPreprocess {
    /// The funnel replaces the statement it is handed with this walked one.
    Replace(tidb_ast::Stmt, tidb_planner::preprocess::PreprocessorReturn),
    /// The funnel is handed the walked statement itself: only the walk's
    /// results.
    Walked(tidb_planner::preprocess::PreprocessorReturn),
}
