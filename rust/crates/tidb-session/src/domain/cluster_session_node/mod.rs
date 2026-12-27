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

//! The convergence node: the wide-SQL session, over cluster storage, over the
//! MySQL wire.
//!
//! Every half of this already existed and was proven on its own. The session
//! driver plans and executes joins, subqueries, aggregates, window functions,
//! `SHOW` and `EXPLAIN` ([`crate::domain::pipeline_session`] serves it over TCP against
//! an in-process catalog). [`tidb_domain_core::cluster_session`] binds that same driver's
//! catalog to real transactional storage. [`tidb_domain_core::cluster_privileges`] turns the
//! cluster's own `mysql.*` rows into the registry the handshake authenticates
//! against. This module is the one node where all three run at once:
//!
//! * the catalog and the accounts are read from the cluster at boot, and the
//!   catalog keeps following the cluster's schema version;
//! * a client authenticates as an account a Go TiDB created;
//! * each connection gets its own [`Session`] whose tables read and write
//!   through [`ClusterTableStorage`];
//! * `COMMIT` publishes the connection's staged writes through the optimistic
//!   2PC, which a Go TiDB then reads back.
//!
//! # The statement lifecycle
//!
//! The connection's tables are built once, against a [`SwappableSnapshot`] slot
//! every table shares; before a statement the connection binds a snapshot into
//! that slot and afterwards takes it back -- whether the statement succeeded or
//! failed, so a failure never leaves a lock behind.
//!
//! *Which* snapshot is the connection's transaction state. Outside `BEGIN` the
//! connection opens one [`StatementSnapshot`] per statement, at its own
//! timestamp, and publishes that statement's writes right after: Go's implicit
//! per-statement transaction. The bind itself costs nothing -- the snapshot is
//! prepared after planning and waited at the statement's FIRST read -- and one statement shape skips the
//! timestamp entirely: an autocommit point get on the clustered handle, which
//! [`ClusterServerSession::declare_read_shape`] declares to the bound snapshot
//! before the statement runs, and which then reads at `u64::MAX`. That
//! declaration is made from the STATEMENT and never from a read, because a
//! read alone cannot tell a point-get `SELECT` from an `UPDATE`'s
//! read-before-write or from one row lookup of a double read. Inside `BEGIN`
//! ... `COMMIT` the connection holds
//! one [`SessionTransaction`], every statement reads through it at the single
//! timestamp `BEGIN` took, and `COMMIT` prewrites the accumulated buffer on
//! that same transaction. That is Go's one `kv.Transaction` per session: later
//! statements do not see commits made after `BEGIN` (repeatable read), and a
//! writer that raced the transaction is rejected at prewrite as a write
//! conflict instead of being silently overwritten.
//!
//! There are FOUR doors onto that state, and the invariant is that they cannot
//! disagree: `explicit` is open exactly when the driver session says a
//! transaction is. Each door was a silently-wrong-answer bug until it was
//! routed, all with the same shape -- the driver's flag flipped, `explicit`
//! left unopened, so every statement read at a fresh timestamp and no racing
//! writer was ever detected.
//!
//! * A text `BEGIN`/`COMMIT`/`ROLLBACK`, through
//!   [`ClusterServerSession::control_transaction`].
//! * A prepared one. It used to be run as an ordinary statement instead; it is
//!   now classified at PREPARE and routed to the same place, so which protocol
//!   carried it does not enter into any of this.
//! * `SET autocommit = 0`, which carries no keyword at all: the store
//!   session's `prepare_statement_context` enters the pending transaction for
//!   the statement about to run (Go `PrepareTxnCtx`), and
//!   [`ClusterServerSession::commit_if_session_left_transaction`] is the
//!   statement that ends the transaction from the inside.
//! * `SAVEPOINT`, which under `autocommit = 0` is Go's `Txn(true)` and so is
//!   itself a transaction opening (`TxnManager::savepoint_checkpoint`).
//!
//! None of them tracks transaction state here. Each asks the driver session,
//! which owns the rules; a second copy that could drift is the bug all four
//! were.
//!
//! A PREPARE is deliberately NOT a fifth door, and that took measuring: Go's
//! `PrepareStmt` does call `PrepareTxnCtx`, but the transaction it leaves is
//! *pending* -- no timestamp, `InTxn()` still false -- so under
//! `autocommit = 0` the first statement that touches data is still what opens
//! one. This node's PREPARE probe RUNS the statement to learn its result
//! columns, so it had to be routed away from the opening
//! ([`ClusterServerSession::probe_statement`]); leaving it there pinned the
//! connection's `start_ts` at PREPARE time and every later statement of that
//! transaction read a snapshot the client never asked for.
//!
//! Writes never touch the slot: they stage into the connection's
//! [`MutationBuffer`], which outlives the statement. A failed statement is
//! rolled back to the buffer snapshot taken before it ran, so an explicit
//! transaction keeps exactly the writes of its statements that succeeded.
//!
//! # DDL: the one stored-schema change this node performs
//!
//! `CREATE TABLE`, `DROP TABLE`, `CREATE DATABASE`, `DROP DATABASE`,
//! `CREATE INDEX`, `DROP INDEX`, and their single-action `ALTER TABLE`
//! spellings are not run by the session driver against
//! its own in-memory catalog -- that copy is a *read* of the cluster's schema,
//! so changing it alone would be a silently wrong answer. They are routed to
//! the [`ClusterDdl`] seam, which publishes the meta-key mutations through the
//! same optimistic 2PC the DML path uses ([`tidb_ddl::real_tikv_ddl`]), and a
//! Go TiDB then sees the object.
//!
//! An index change publishes a second thing in that same transaction: the
//! entries the rows the table ALREADY holds owe it. They are staged by the very
//! `TableCommon` call an `INSERT` maintains an index with, over this seam's own
//! storage -- see [`RealClusterDdl`]'s backfiller -- because an index that
//! exists and holds nothing loses rows from every query routed through it,
//! with no error anywhere.
//!
//! Two catalogs have to catch up afterwards, and they do it at different
//! moments for different reasons:
//!
//! * **The node's**, immediately. [`RealClusterDdl`] runs one reload pass
//!   inline on the statement's own thread rather than waiting up to `lease/2`
//!   for [`Syncer`]'s tick -- this node is the one that wrote the
//!   change, so it needs no notification to know about it. Both publishers
//!   swap the whole catalog into the same slot, so they cannot interleave.
//! * **The connection's**, at its next statement. A connection's tables are
//!   built once, over the snapshot slot they share, so a table created after
//!   the connection opened has no entry at all; [`ClusterServerSession`]
//!   rebuilds that catalog -- against the same storage handles, leaving the
//!   slot and the staged writes untouched -- whenever the node's schema
//!   version has moved past the one the connection was built from. Never
//!   inside an explicit transaction: its statements keep the schema its
//!   `BEGIN` saw, exactly as they keep its snapshot.
//!
//! # Accounts: the other stored state this node writes
//!
//! `CREATE USER`, `DROP USER`, `GRANT`, `REVOKE` and `SET PASSWORD` are the
//! same shape of problem as the DDL above -- the account table is a *read* of
//! the cluster's `mysql.*` rows -- and take the same shape of answer: the
//! [`ClusterAccountWriter`] seam. What differs is that the statement's meaning
//! is not re-derived from the AST at all; the session driver runs it against a
//! scratch account table read from the cluster inside the change's own
//! transaction, and the seam writes back whatever that table now says.
//! [`tidb_domain_core::cluster_account_seam`] states why, and what a failure leaves
//! behind.
//!
//! # What this mode refuses, and why
//!
//! * Every stored-schema change the cluster DDL path cannot express: `ALTER`,
//!   `TRUNCATE`, `RENAME`, `CREATE VIEW`/`SEQUENCE`, the index shapes whose
//!   entries this node would not go on to maintain (prefix, expression,
//!   partial, `GLOBAL`, `FULLTEXT`/`SPATIAL`/`VECTOR`), and the
//!   `CREATE TABLE` clauses [`tidb_ddl_build::table_info_build`] refuses (foreign
//!   keys, partitions, ...). Each is refused with its own reason rather than a
//!   generic unsupported error.
//! * A table the storage tier cannot lay out (a view, a sequence, a
//!   partitioned table, one mid-DDL). [`cluster_session_catalog`] reports each
//!   by name with its exact reason, and the node prints them at boot rather
//!   than letting them vanish.
//!
//! Everything else the session driver can answer -- including `SHOW` and
//! `information_schema` over the loaded catalog -- runs, and reports the
//! driver's own error where it cannot.
//!
//! [`ClusterTableStorage`]: tidb_store_driver_txn::cluster_storage::ClusterTableStorage
//! [`StatementSnapshot`]: tidb_store_driver_txn::cluster_table_storage::StatementSnapshot
//! [`SessionTransaction`]: tidb_store_driver_txn::cluster_table_storage::SessionTransaction

use tidb_planner::optimize::PlanCacheContext as _;
use tidb_executor::ddl_exec::TemporaryTableDdlExec;
use crate::statement_lifecycle::CatalogFollowing as _;
use crate::store_session::StoreTxnOps;
use std::sync::{Arc, Weak};
use tidb_goruntime::sync::Mutex;
use std::time::Duration;
use tidb_executor::compiler::PreparedAstCompile;
use tidb_executor::compiler::PrepareExec;
use tidb_executor::ddl_exec::DdlExec as _;
use tidb_executor::stats_exec::StatsExec as _;
use tidb_executor::stmt_ctx_build::ResetContextOfStmt;

use crate::domain::resultset_source::ResultSetSource;
use crate::identity::CompiledExecutor;
use tidb_privilege::PrivilegeRegistry;
use crate::{GlobalSysvars, Session, StmtKind, StmtOutput};
use tidb_ast::Stmt;
use tidb_infoschema_issyncer::catalog_watch::InfoCache;
use tidb_infoschema::SessionExtendedInfoSchema;
use tidb_infoschema_issyncer::real_tikv_catalog::SnapshotMetaSnapshot;
use tidb_infoschema_isvalidator::SchemaValidator;
use tidb_stats_handle_storage::cluster_load_stats::prepare_cluster_load_stats_parsed;
use tidb_executor_lockstats::{prepare_cluster_stats_lock_parsed, ClusterStatsLockStatement};
use tidb_stats_handle_syncload::stats_watch::SharedStats;
use tidb_executor::access_path::StatementReadShape;
use tidb_kv::cluster_storage::ClusterSnapshot;
use tidb_store_driver_txn::cluster_storage::{ClusterTableStorage, MutationBuffer, SwappableSnapshot};
use tidb_planner::transaction_control::{
    classify_transaction_control_stmt, TransactionControl,
};
use tidb_kv::transaction::SchemaLeaseChecker;

use tidb_domain_core::cluster_account_seam::ClusterAccountWriter;
#[cfg(test)]
use tidb_executor::cluster_analyze_seam::ClusterAnalyze;
use tidb_domain_core::cluster_session::{cluster_session_catalog_with_templates, SkippedTable};
use tidb_domain_core::cluster_sysvar_seam::ClusterSysvarWriter;
use crate::domain::pipeline_session::MaterializedResultSetSource;
use crate::domain::session_api::{ConnectionKillTarget, GeneralExecuteOutcome, PreparedGeneral, QueryResult, SessionContext};
use tidb_terror::MysqlError;
use tidb_executor::ddl_exec::WriteOutcome;

/// The PD/TiKV control-plane deadline this node's boot and statements use.
pub const CONTROL_PLANE_TIMEOUT: Duration = Duration::from_secs(5);

/// Pinned Go `statistics/handle.StatsOwnerKey`.
pub const STATS_OWNER_KEY: &str = "/tidb/stats/owner";
/// Pinned Go `statistics/handle.StatsPrompt`.
pub const STATS_OWNER_PROMPT: &str = "stats";

pub(crate) mod advisory_locks;
mod binding_maintenance;
mod catalog_follower;
pub use binding_maintenance::init_binding_handle;
use tidb_ddl::worker as ddl;
use crate::statement_lifecycle::{ReadStatement, StatementLifecycle};
use crate::txn_manager::{CommitHooks, CommitTxnRegions, TxnManager};
#[cfg(test)]
use tidb_store_driver_txn::cluster_table_storage::LockKeysOutcome;
mod node_conn_keyspace;
mod node_services;
pub use node_services::{node_services, NodeServices};
mod non_transactional_dml;
mod plan_replayer_load;
mod prefetch;
mod record_set;
use tidb_domain_core::schema_sync;
mod statistics;
mod test_session;
use tidb_domain_core::cluster_transactions as transactions;

pub use ddl::{ClusterDdl, RealClusterDdl};
pub use transactions::{ClusterTransactions, OpenClusterTransaction, RealClusterTransactions};

/// Go `Compile`'s plan kind for one statement, as the node dispatches on
/// it: [`ClusterServerSession::compile`].
enum CompiledStatement {
    /// A stored-state change, lowered (Go `core.DDL`, `core.Analyze`,
    /// `core.LoadStats` and the statistics-lock plans).
    StoredState(StatementRoute),
    /// Go `core.Set`: `SetExecutor`, whose GLOBAL assignments write through
    /// the session's domain services.
    Set,
    /// Go `core.Simple` for an account statement, which the node commits
    /// ahead of where Go's executor calls `NewTxnInStmt`
    /// ([`ClusterServerSession::run_account_executor`]).
    AccountSimple,
    /// A plan with no result schema: Go's Insert/Update/Delete and the other
    /// write plans, answered with an OK packet.
    Write,
    /// Go `core.Simple` for the other statements the session runs itself.
    Simple,
    /// Go `core.Trace`.
    Trace,
    /// A plan with a result schema.
    Query,
}

/// The executor Go's `executorBuilder.build` picks for a compiled plan
/// ([`ClusterServerSession::route_for`]), where this node runs it rather
/// than the session's own statement path.
enum StatementRoute {
    /// Changes nothing stored outside this process.
    Ordinary,
    /// Go `DDLExec`: the implicit commit, the DDL executor's checks and the
    /// job(s) ([`ClusterServerSession::run_ddl_exec`]).
    DdlExec,
    /// DDL the session's `DDLExec` answers without a job (Go
    /// `DDLExec.Next` over a LOCAL temporary table).
    SessionDdl,
    /// One `ANALYZE TABLE`, per table it named.
    Analyze(Box<tidb_planner::plan_builder::analyze::Analyze>, Option<crate::identity::BuildContext>),
    /// One LOAD STATS statement awaiting its client-local file bytes.
    LoadStats,
    /// One foreground dump of this node's pending statistics deltas.
    FlushStatsDelta {
        objects: Vec<tidb_ast::StatsObject>,
        cluster: bool,
        /// The planned (fully qualified) statement's text.
        sql: String,
    },
    /// One persisted `LOCK STATS` or `UNLOCK STATS` operation.
    StatsLock(ClusterStatsLockStatement),
    /// One `DROP STATS`, over the physical ids Go's `executeDropStats` names.
    DropStats(Vec<i64>),
    /// One `REFRESH STATS` on this instance (Go
    /// `executeRefreshStatsOnCurrentInstance`), its objects qualified.
    /// With the planned (fully qualified) statement's text.
    RefreshStats(Box<tidb_ast::RefreshStatsStmt>, String),
    /// Go `broadcast`: the statement every TiDB runs from remote.
    Broadcast(String),
}


/// What [`ClusterServerSession::run_statement`] left for its caller.
enum Executed {
    /// The statement answered with an OK packet's outcome.
    Done(WriteOutcome),
    /// A query compiled; its record set is the caller's to open, inside
    /// the `session.ExecuteStmt` region still held.
    Query(tidb_tracing::ThreadRegionScope),
    /// An `ADMIN TRACE` compiled; the wrapped statement is the caller's to run.
    Trace,
}

/// The statement an `ADMIN TRACE` plan wraps.
fn trace_of(stmt: &Stmt) -> &tidb_ast::TraceStmt {
    let Stmt::Admin(admin) = stmt else {
        unreachable!("a TRACE plan compiles from ADMIN TRACE")
    };
    let tidb_ast::AdminStmt::Trace(trace) = admin.as_ref() else {
        unreachable!("a TRACE plan compiles from ADMIN TRACE")
    };
    trace
}

use tidb_domain_core::domain::*;
pub(crate) use tidb_domain_core::sys_session::stats_session_error;
mod dxf_sessions;
pub(crate) use dxf_sessions::run_import_query_on_worker;
mod sessions;
mod ttl_sessions;
mod mv_service_sessions;
mod upgrade_session;
pub use upgrade_session::{
    bootstrap_sql_file, do_bootstrap_sql_file, check_bootstrapped, do_dml_works, init_privilege_loop_session, load_global_vars_from_system_db, provision_accounts,
    run_upgrade, with_starter_session,
};
pub use login_policy::DomainLoginPolicy;
pub use sessions::*;
mod cross_ks_session;
pub use cross_ks_session::{CrossKsSessionResources, SchemaCoordinator, create_cross_ks_session, new_cross_ks_session_pool};
pub(crate) use cross_ks_session::create_cross_ks_session_over;
pub use settings::DomainSessionSettings;
pub use test_session::DomainTestSessions;

/// The store half of Go's `session`: the fields `session.go` keeps beside
/// `sessionVars` for a session over a store -- its domain, its `txn`
/// (`LazyTxn` under the `TxnManager`), the snapshot its tables read through,
/// the schema it follows and the connection's OK-packet state. A
/// [`Session`] over a store holds one in `Session::node`.
pub struct NodeConn {
    /// Go `domain.GetDomain(sctx)`: the node's domain this session runs in.
    domain: Option<Arc<Domain>>,
    /// Go `session.store`: independent of the optional Domain.
    transactions: Arc<dyn ClusterTransactions>,
    /// Go `session.infoCache`: independent of the optional Domain.
    catalog: Arc<InfoCache>,
    /// Go `session.store.GetKeyspace` for a domain-free target session.
    cross_ks_store: Option<Arc<CrossKsSessionResources>>,
    /// Go `sessiontxn.TxnManager` with its `LazyTxn`.
    txn: TxnManager,
    /// The slot every table of the session reads through; rebound per
    /// statement.
    pub(crate) slot: crate::statement_lifecycle::SnapshotSlot,
    /// The catalog the session follows.
    follower: catalog_follower::CatalogFollower,
    commit_hooks: crate::store_session::CommitHooksFactory,
    /// This connection's staged writes, published by `COMMIT` (or by the end
    /// of an autocommit statement).
    buffer: MutationBuffer,
    /// This connection's id, the registry's key.
    connection_id: u64,
    /// Go `QueryCtx.AffectedRows` / `LastInsertID` of the last statement
    /// Go `QueryCtx.ExecuteStmt` answered without a result set.
    ok_packet: WriteOutcome,
    /// Go `LoadDataVarKey` / `LoadStatsVarKey`: the statement a LOCAL load
    /// parked until the connection brings the client's file.
    parked_local_infile: Option<ParkedLocalInfile>,
    /// Go `TxnCtx.CreateTime` of the transaction the running statement's
    /// `NewTxnInStmt` opened.
    new_txn_in_stmt: Option<std::time::Instant>,
    /// Go `session.store` when it is a testkit mock store: the store the
    /// session keeps alive (`None` on a server, whose store outlives every
    /// connection).
    pub(crate) store: Option<Arc<crate::domain::mock_store::MockStoreDomain>>,
}

impl NodeConn {
    /// Go `txnManager.events` of this connection's transaction manager.
    #[cfg(test)]
    pub(crate) fn txn_events_for_test(&self) -> &crate::txn_manager::TxnEvents {
        self.txn.events()
    }

}

/// One [`Session`] over a store with its store half ([`NodeConn`]) lent
/// beside it: the receiver of every step Go's `session` takes on its store.
///
/// The session's `node` is out while this lives; [`Session::node_conn`]
/// lends it and dropping the value puts it back.
pub struct ClusterServerSession<'s> {
    session: &'s mut Session,
    node: NodeLoan<'s>,
    /// The session's vardef snapshot, entered on this thread while the store
    /// half is lent; leaving restores the caller's.
    _vardef: Option<tidb_vardef::snapshot::EnteredVardef>,
    /// The domain's info syncer, entered beside the vardef snapshot: the
    /// statement's PD calls go to its keyspace's managers (design §6.2).
    _info_syncer: Option<tidb_domain_infosync::info_syncer::EnteredInfoSyncer>,
}

/// The store half a [`ClusterServerSession`] works on: taken from the
/// session (and put back on drop) or reborrowed from another loan.
enum NodeLoan<'s> {
    Taken(Option<Box<NodeConn>>),
    Borrowed(&'s mut NodeConn),
}

impl std::ops::Deref for NodeLoan<'_> {
    type Target = NodeConn;
    fn deref(&self) -> &NodeConn {
        match self {
            NodeLoan::Taken(node) => node.as_deref().expect("a lent store half"),
            NodeLoan::Borrowed(node) => node,
        }
    }
}

impl std::ops::DerefMut for NodeLoan<'_> {
    fn deref_mut(&mut self) -> &mut NodeConn {
        match self {
            NodeLoan::Taken(node) => node.as_deref_mut().expect("a lent store half"),
            NodeLoan::Borrowed(node) => node,
        }
    }
}

impl Drop for ClusterServerSession<'_> {
    fn drop(&mut self) {
        if let NodeLoan::Taken(node) = &mut self.node {
            self.session.node = node.take();
        }
    }
}

impl Session {
    /// Go `session.IsCrossKS`.
    pub fn is_cross_ks(&self) -> bool {
        self.cross_ks
    }
    /// Lends this session's store half beside it for one step on the store.
    ///
    /// # Panics
    ///
    /// On a session with no store.
    pub fn node_conn(&mut self) -> ClusterServerSession<'_> {
        let node = self.node.take().expect("a session on the store");
        // The statement runs under the session's own keyspace values (design
        // §6.3): the DDL it submits reads them on this thread, whichever
        // caller runs it (a connection, an internal or pooled session).
        let vardef = tidb_vardef::snapshot::enter(self.vars.vardef());
        let info_syncer = node
            .domain
            .as_ref()
            .and_then(|domain| domain.info_syncer())
            .map(|syncer| tidb_domain_infosync::info_syncer::enter(Arc::clone(syncer)));
        ClusterServerSession {
            session: self,
            node: NodeLoan::Taken(Some(node)),
            _vardef: Some(vardef),
            _info_syncer: info_syncer,
        }
    }

    /// This session's store half.
    ///
    /// # Panics
    ///
    /// On a session with no store.
    pub(crate) fn node(&self) -> &NodeConn {
        self.node.as_deref().expect("a session on the store")
    }
}

impl NodeConn {
    /// Go `session.GetStore().GetCodec().GetKeyspaceID`.
    pub(crate) fn keyspace_id(&self) -> u32 { self.transactions.keyspace_id() }
    /// Go `session.GetLatestInfoSchema`.
    pub(crate) fn latest_info_schema(&self) -> Arc<SessionExtendedInfoSchema> {self.catalog.get_latest()}
    /// Go `domain.GetDomain(sctx)`.
    pub(crate) fn domain(&self) -> &Arc<Domain> {
        self.domain.as_ref().expect("Go domain.GetDomain requires a domain-bound session")
    }

    /// The tables this connection's catalog left out, with their reasons.
    #[must_use]
    pub fn skipped_tables(&self) -> &[SkippedTable] {
        &self.follower.skipped
    }
}

impl<'s> ClusterServerSession<'s> {
    /// Go `Session.Txn(false)` formatted by `LazyTxn.GoString`.
    pub fn txn_go_string(&self) -> String { self.node.txn.go_string() }

    /// Go `TransactionContext.GetKeyInPessimisticLockCache`.
    pub fn get_key_in_pessimistic_lock_cache(&self, key: &[u8]) -> Option<Vec<u8>> {
        self.node
            .txn
            .explicit()
            .and_then(|txn| txn.pessimistic_lock_cache())
            .and_then(|cache| cache.get_key_in_pessimistic_lock_cache(key))
            .flatten()
    }

    /// The same session and store half for a shorter borrow, as a step that
    /// lends the connection to a result it returns needs.
    pub(crate) fn reborrow(&mut self) -> ClusterServerSession<'_> {
        ClusterServerSession {
            session: &mut *self.session,
            node: NodeLoan::Borrowed(&mut self.node),
            _vardef: None,
            _info_syncer: None,
        }
    }
}

/// The server file an `EXPLAIN EXPLORE REPLAYER 'file'` loads.
fn explore_replayer_file(stmt: &Stmt) -> Option<&str> {
    let Stmt::Admin(admin) = stmt else {
        return None;
    };
    let tidb_ast::AdminStmt::Explain(explain) = admin.as_ref() else {
        return None;
    };
    match &explain.target {
        tidb_ast::ExplainTarget::ExploreReplayer(path) => Some(path),
        _ => None,
    }
}

/// The client file a `PLAN REPLAYER LOAD 'file'` restores.
fn plan_replayer_load_file(stmt: &Stmt) -> Option<&str> {
    let Stmt::Admin(admin) = stmt else {
        return None;
    };
    let tidb_ast::AdminStmt::PlanReplayer(replayer) = admin.as_ref() else {
        return None;
    };
    match replayer.as_ref() {
        tidb_ast::PlanReplayerStmt::Load(path) => Some(path),
        _ => None,
    }
}

/// The client file a `PLAN REPLAYER DUMP EXPLAIN 'file'` reads its
/// statements from.
fn plan_replayer_dump_file(stmt: &Stmt) -> Option<&str> {
    let Stmt::Admin(admin) = stmt else {
        return None;
    };
    let tidb_ast::AdminStmt::PlanReplayer(replayer) = admin.as_ref() else {
        return None;
    };
    let tidb_ast::PlanReplayerStmt::Dump { target, .. } = replayer.as_ref() else {
        return None;
    };
    match target.as_ref() {
        tidb_ast::PlanReplayerTarget::File(path) => Some(path),
        _ => None,
    }
}

/// A LOAD DATA LOCAL, LOAD STATS or PLAN REPLAYER DUMP of a file waiting for
/// the client's file.
struct ParkedLocalInfile {
    sql: String,
    stmt: Stmt,
    path: String,
}

impl ClusterServerSession<'_> {
    /// Go `session.Close` on the store: run by [`Session`]'s drop.
    pub(crate) fn close(&mut self) {
        // Go session.Close rolls back before releasing session/process state.
        // The same path retires history, native locks, schema pins and buffers.
        let _ = self.discard_explicit();
        // Go `session.Close` then releases the session's table locks
        // through the DDL (`UnlockTables`), logging a failure. The release
        // runs through the cluster job, never the in-process catalog the
        // driver session would otherwise edit when it drops.
        // A cross-keyspace session has no Domain to ask for a DDL executor.
        if self.session.has_locked_tables() && tidb_config::config_tree::config::table_lock_enabled() {
            let delay = tidb_config::config_tree::config::table_lock_delay_clean();
            if delay > 0 {
                tidb_goruntime::proc::sleep(std::time::Duration::from_millis(delay));
            }
            let held = self.session.get_all_table_locks();
            let failed = self
                .node
                .domain()
                .ddl
                .unlock_tables(held, &self.session.ddl_statement_context())
                .is_err();
            if failed {
                tidb_logutil::bg_logger().error(
                    "release table lock failed",
                    &[tidb_log::Field::new(
                        "conn",
                        tidb_log::Value::U64(self.session.connection_id()),
                    )],
                );
            }
        }
        // Go `session.Close`: `GlobalBuiltinFunctionsUsage.Collect`.
        self.session.collect_builtin_function_usage();
    }
}

/// Go `executor.Compile` of a transaction statement's `Simple` plan
/// (`planner.Preprocess`, `planner.Optimize`) handing over to
/// `session.runStmt`, which logs the statement's text. Nothing on an
/// untraced thread.
fn compile_simple_statement(sql: &str) {
    if tidb_tracing::current_span().is_none() {
        return;
    }
    tidb_tracing::begin_thread_region("executor.Compile", Some(sql.to_owned()));
    tidb_tracing::start_thread_region("planner.Preprocess").end();
    tidb_tracing::start_thread_region("planner.Optimize").end();
    tidb_executor::driver::begin_run_stmt_region();
}

/// Go `ExecStmt.handleNoDelayExecutor` and, under it, `*executor.SimpleExec`'s
/// `exec.Next` region; both end when the value drops.
struct SimpleExecRegions {
    // Dropped in declaration order: the executor's call ends first.
    _next: tidb_tracing::ThreadRegion,
    _handle: tidb_tracing::ThreadRegion,
}

impl SimpleExecRegions {
    fn begin() -> Self {
        let handle = tidb_tracing::start_thread_region_ex("executor.handleNoDelayExecutor");
        let next = tidb_tracing::start_thread_region_ex("*executor.SimpleExec.Next");
        Self {
            _next: next,
            _handle: handle,
        }
    }
}

/// The node's [`crate::txn_manager::SchemaPins`]: its MDL registry, and the
/// session's own slot in it. Every statement pins the schema; with the slot
/// kept, a pin takes no read of the registry every connection shares.
struct NodeSchemaPins {
    registry: Arc<tidb_ddl::schema_sync::SchemaPinRegistry>,
    slot: std::sync::OnceLock<(u64, Arc<tidb_ddl::schema_sync::ConnPinSlot>)>,
}

impl NodeSchemaPins {
    fn new(registry: Arc<tidb_ddl::schema_sync::SchemaPinRegistry>) -> Self {
        Self { registry, slot: std::sync::OnceLock::new() }
    }
}

impl crate::txn_manager::SchemaPins for NodeSchemaPins {
    fn hold(&self, connection_id: u64, version: i64) -> Box<dyn Send> {
        let (kept_id, slot) = self.slot.get_or_init(|| (connection_id, self.registry.connection(connection_id)));
        if *kept_id == connection_id {
            Box::new(tidb_ddl::schema_sync::SchemaPinGuard::hold(slot, version))
        } else {
            Box::new(self.registry.hold(connection_id, version))
        }
    }
}

/// What a commit reads off this node: the schema lease checker, the binding
/// cache and the catalog a write-conflict message is rewritten against.
struct NodeCommitHooks {
    /// What every statement's hooks share: cloned from the node once per
    /// session, so building a statement's hooks takes no node-wide count.
    shared: Arc<NodeCommitShared>,
    schema_version: i64,
}

/// The node's half of a session's [`NodeCommitHooks`].
pub(crate) struct NodeCommitShared {
    pub(crate) schema_validator: Option<Arc<SchemaValidator>>,
    /// The node's MDL record and this connection's key in it, where the
    /// tables the transaction skipped MDL on are kept (fd418040e3b).
    pub(crate) schema_pins: Arc<tidb_ddl::schema_sync::SchemaPinRegistry>,
    pub(crate) connection_id: u64,
    /// This connection's slot in `schema_pins`, kept once first read: a
    /// commit and each autocommit read's end ask it, with no lookup in the
    /// registry every connection shares.
    pub(crate) pin_slot: std::sync::OnceLock<Arc<tidb_ddl::schema_sync::ConnPinSlot>>,
    /// The session's catalog (Go `GetTxnInfoSchema`'s owner), taken from the
    /// session at its first statement: a node session keeps one catalog for
    /// its life, so the statements' hooks share it instead of each cloning
    /// the session's handles.
    pub(crate) catalog: std::sync::OnceLock<crate::SharedCatalog>,
}

impl NodeCommitHooks {
    /// The hooks of one statement over `shared`.
    pub(crate) fn boxed(
        shared: &Arc<NodeCommitShared>,
        schema_version: i64,
        catalog: impl FnOnce() -> crate::SharedCatalog,
    ) -> Box<dyn CommitHooks> {
        shared.catalog.get_or_init(catalog);
        Box::new(Self { shared: Arc::clone(shared), schema_version })
    }

    fn catalog(&self) -> &crate::SharedCatalog {
        self.shared.catalog.get().expect("a statement's commit hooks are built after its session's catalog")
    }
}

impl CommitHooks for NodeCommitHooks {
    /// Go `SetOptionsBeforeCommit` (`base.go:560-616`): the checker a commit
    /// carries -- the node's validator and the schema version this
    /// transaction was planned against (`GetTxnInfoSchema().SchemaMetaVersion()`:
    /// the version pinned at `BEGIN`, or the autocommit statement's own).
    /// The physical tables it wrote and the MDL switch are read at commit.
    ///
    /// Go `RecordSkippedMDL` records each skipped table with its physical
    /// partition IDs, and `SetOptionsBeforeCommit` leaves temporary tables
    /// out of the skipped IDs it validates (fd418040e3b); both are read here
    /// off the transaction's infoschema.
    fn schema_lease_checker(&self, skipped_mdl_table_ids: &[i64]) -> Option<Arc<dyn SchemaLeaseChecker>> {
        let mut skipped = Vec::new();
        if !skipped_mdl_table_ids.is_empty() {
            let catalog = self
                .catalog()
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            for &table_id in skipped_mdl_table_ids {
                let info = catalog.table_info_by_id(table_id);
                if info
                    .as_ref()
                    .is_some_and(|info| info.read().temp_table_type != tidb_model::TempTableType::NONE)
                {
                    continue;
                }
                skipped.push(table_id);
                if let Some(partition) = info.and_then(|info| info.read().get_partition_info()) {
                    skipped.extend(partition.read().definitions.snapshot().iter().map(|def| def.id));
                }
            }
            skipped.sort_unstable();
            skipped.dedup();
        }
        self.shared.schema_validator.as_ref().map(|validator| {
            Arc::new(
                tidb_domain_core::domain::schema_lease::SessionSchemaLeaseChecker::new(
                    Arc::clone(validator),
                    self.schema_version,
                )
                .with_skipped_mdl_table_ids(skipped),
            ) as Arc<dyn SchemaLeaseChecker>
        })
    }

    fn skipped_mdl_tables(&self) -> Vec<(i64, bool)> {
        self.shared
            .pin_slot
            .get_or_init(|| self.shared.schema_pins.connection(self.shared.connection_id))
            .skipped_mdl_tables()
    }

    /// Go `doCommitWithRetry`'s `tryReplaceWriteConflictError`
    /// (`pkg/session/session.go:862`), against the transaction's infoschema
    /// (`GetTxnInfoSchema`): the connection's catalog, which is not rebuilt
    /// while a transaction is open.
    fn rewrite_write_conflict(&self, error: MysqlError) -> MysqlError {
        if error.cause_of::<tidb_kv::driver::transaction_error::WriteConflictArgs>().is_none() {
            return error;
        }
        let catalog = self
            .catalog()
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let redaction = tidb_kv::driver::transaction_error::Redaction::current();
        transactions::try_replace_write_conflict_error(error, redaction, |table_id| {
            catalog
                .table_names_by_id(table_id)
                .map(|(schema, table)| (Some(schema), table))
        })
    }
}

impl<'s> ClusterServerSession<'s> {

    /// What a commit reads off the server, for the schema version the session
    /// is following now.
    #[must_use]
    pub fn commit_hooks(&self) -> Box<dyn CommitHooks> {
        (self.node.commit_hooks)(&self.session, self.node.follower.schema_version())
    }

    /// The borrowed context one statement runs in.
    /// Hands the staged buffer back to the DDL step that lent it (see
    /// [`TxnManager::release_buffer`]); the session closes over a fresh one.
    pub(crate) fn release_step_buffer(&mut self) {
        let node = &mut *self.node;
        node.txn.release_buffer();
        node.buffer = MutationBuffer::new();
    }

    /// See [`StatementLifecycle::retry_after_query_error`].
    pub fn retry_after_query_error(&mut self, error: &MysqlError) -> Result<bool, MysqlError> {
        self.lifecycle().retry_after_query_error(error)
    }

    /// The statement lifecycle over this session and its node.
    pub fn lifecycle(&mut self) -> StatementLifecycle<'_> {
        let node = &mut *self.node;
        let hooks = crate::txn_manager::CommitHooksSource {
            factory: &node.commit_hooks,
            schema_version: node.follower.schema_version(),
        };
        StatementLifecycle {
            session: &mut self.session,
            txn: &mut node.txn,
            slot: &node.slot,
            follower: &mut node.follower,
            hooks,
        }
    }

    /// The `SimpleExec` transaction statements (`BEGIN`, `COMMIT`,
    /// `ROLLBACK`, `SAVEPOINT`, `RELEASE SAVEPOINT`) over this session's
    /// transaction manager: [`tidb_executor::simple::txn_control::TxnControlExec`] with the
    /// store half through [`StoreTxnOps`].
    pub fn control_transaction_stmt(&mut self, stmt: &Stmt) -> Result<Option<bool>, MysqlError> {
        let hooks = self.commit_hooks();
        let node = &mut *self.node;
        let mut ops = StoreTxnOps {
            txn: &mut node.txn,
            slot: &node.slot,
            follower: &mut node.follower,
            hooks,
        };
        tidb_executor::simple::txn_control::TxnControlExec::control_transaction_stmt(&mut *self.session, stmt, &mut ops)
            .map_err(MysqlError::from)
    }

    /// Go `sessiontxn.NewTxn` (`pkg/ddl/session.Session.Begin`, `mode`
    /// optimistic) and `EnterNewTxn` pessimistic (`BeginPessimistic`): the
    /// transaction a `BEGIN` of `mode` opens, entered through the session's
    /// API rather than a statement, so nothing reaches the statement
    /// observers (slow log, statement summary), as nothing does in Go.
    pub fn new_txn(&mut self, mode: tidb_ast::TransactionMode) -> Result<(), MysqlError> {
        let begin = Stmt::Session(tidb_ast::NodeBox::new(tidb_ast::SessionStmt::Begin(Box::new(
            tidb_ast::BeginStmt {
                mode,
                ..tidb_ast::BeginStmt::default()
            },
        ))));
        self.end_or_enter_txn(&begin)
    }

    /// Go `Session.Txn().StartTS()` of the transaction [`Self::new_txn`]
    /// opened.
    pub fn explicit_start_ts(&self) -> Option<u64> {
        self.node.txn.explicit().map(|transaction| transaction.start_ts())
    }

    /// Go `store.CurrentVersion(kv.GlobalTxnScope).Ver`.
    pub fn store_current_version(&self) -> Result<u64, String> {
        self.node.transactions.fresh_timestamp()
    }

    /// Go `StmtCommit` + `CommitTxn` (`pkg/ddl/session.Session.Commit`).
    pub fn commit_txn(&mut self) -> Result<(), MysqlError> {
        let commit = Stmt::Session(tidb_ast::NodeBox::new(tidb_ast::SessionStmt::Commit(
            tidb_ast::CompletionType::Default,
        )));
        self.session.reset_transaction_scope();
        self.end_or_enter_txn(&commit)?;
        self.commit_explicit()
    }

    /// Go `RollbackTxn` (`pkg/ddl/session.Session.Rollback`).
    pub fn rollback_txn(&mut self) -> Result<(), MysqlError> {
        let rollback = Stmt::Session(tidb_ast::NodeBox::new(tidb_ast::SessionStmt::Rollback {
            savepoint: None,
            completion: tidb_ast::CompletionType::Default,
        }));
        self.session.reset_transaction_scope();
        self.end_or_enter_txn(&rollback)
    }

    /// The transaction half of a `BEGIN`/`COMMIT`/`ROLLBACK`; a failure that
    /// ended the session's transaction leaves no store transaction behind.
    fn end_or_enter_txn(&mut self, stmt: &Stmt) -> Result<(), MysqlError> {
        if let Err(error) = self.control_transaction_stmt(stmt) {
            if self.node.txn.explicit().is_some() && !self.session.in_transaction() {
                self.discard_explicit()?;
            }
            return Err(error);
        }
        self.session.refresh_process_status();
        Ok(())
    }

    /// Go `sessiontxn.NewTxnInStmt` for the executor of the running
    /// statement: [`Session::new_txn_in_stmt`] over this session's
    /// transaction manager, when a transaction is open.
    pub fn new_txn_in_stmt(&mut self) -> Result<(), MysqlError> {
        if self.node.txn.explicit().is_none() && !self.session.in_transaction() {
            return Ok(());
        }
        let hooks = self.commit_hooks();
        let node = &mut *self.node;
        let mut ops = StoreTxnOps {
            txn: &mut node.txn,
            slot: &node.slot,
            follower: &mut node.follower,
            hooks,
        };
        self.session
            .new_txn_in_stmt(&mut ops)
            .map_err(MysqlError::from)
    }

    /// Rebinds the session's tables to the latest catalog, unless a
    /// transaction has pinned the one it started with.
    pub fn rebuild_catalog_if_stale(&mut self) {
        let node = &mut *self.node;
        node.follower.rebuild_if_stale(&mut self.session, &node.txn);
    }

    /// Go `PrepareTxnCtx` for the statement about to run: follows the catalog,
    /// then enters the `autocommit = 0` transaction (pending: it takes a
    /// timestamp at the first statement that activates it).
    pub fn prepare_statement_context(
        &mut self,
        resource_group: &str,
        read_only: bool,
    ) -> Result<(), MysqlError> {
        self.session.reset_statement_retargets_txn_resource_group();
        // Go `executeStmtImpl`: `PrepareTxnCtx`, then
        // `loadCommonGlobalVariablesIfNeeded` (a no-op once the statement's
        // parse took the copy).
        self.session
            .load_common_global_variables_if_needed()
            .map_err(MysqlError::from)?;
        self.rebuild_catalog_if_stale();
        if read_only && self.node.txn.explicit().is_none() && !self.session.in_transaction() {
            let vars = self.session.vars();
            if vars.snapshot_ts() != 0 || vars.read_staleness() != 0 {
                return Ok(());
            }
        }
        let node = &mut *self.node;
        node.txn.enter_if_autocommit_off(
            &self.session,
            resource_group,
            node.follower.schema_version(),
        );
        // Go `SetOptionsOnTxnActive` reads the session values when the
        // transaction activates, so a pending one follows each statement's.
        if let Some(transaction) = self.node.txn.explicit() {
            let session = &self.session;
            transaction.set_activation_options(&mut || TxnManager::statement_transaction_options(session));
        }
        Ok(())
    }

    /// Runs one client statement after refreshing the catalog and opening any
    /// implicit transaction. A pessimistic statement's locking point reads
    /// lock inside execution with returned row values (Go
    /// `PointGetExecutor.getAndLock`, `InitReturnValues` /
    /// `SetPessimisticLockCache`), through `TableStorage::lock_keys`.
    pub fn with_prelocked_statement<T>(
        &mut self,
        shape: StatementReadShape,
        resource_group: &str,
        is_dml: bool,
        run: impl FnMut(&mut Session) -> Result<T, MysqlError>,
    ) -> Result<T, MysqlError> {
        self.prepare_statement_context(
            resource_group,
            shape != StatementReadShape::Write,
        )?;
        self.lifecycle()
            .with_bound_statement(shape, resource_group, true, is_dml, run)
    }

    /// [`Self::with_prelocked_statement`] for work the CLIENT did not ask to
    /// run: the PREPARE probe, which executes a query only to learn its result
    /// columns.
    ///
    /// The one thing it must not do is open the transaction `autocommit = 0`
    /// implies. Go's `PrepareStmt` calls `PrepareTxnCtx` too
    /// (`pkg/session/session.go:3171`), but with a nil statement and through
    /// `EnterNewTxnBeforeStmt`, which leaves the transaction *pending*: no
    /// timestamp is spent and the first statement that really reads is what
    /// takes one. Captured: `@@tidb_current_ts` is `0` after a PREPARE under
    /// `autocommit = 0`, and a read issued after another session's commit sees
    /// the NEW value. An already-open transaction is read through as usual.
    pub fn probe_statement<T>(
        &mut self,
        shape: StatementReadShape,
        resource_group: &str,
        run: impl FnMut(&mut Session) -> Result<T, MysqlError>,
    ) -> Result<T, MysqlError> {
        self.rebuild_catalog_if_stale();
        self.lifecycle()
            .with_bound_statement(shape, resource_group, false, false, run)
    }

    /// Runs an ordinary write statement (INSERT, UPDATE, DELETE and the like)
    /// through the statement lifecycle and answers its affected-row count and
    /// last insert id.
    pub fn run_ordinary_write(
        &mut self,
        sql: &str,
        stmt: &Stmt,
    ) -> Result<(u64, u64), MysqlError> {
        let owned = sql.to_owned();
        let resource_group = self.session.statement_resource_group(stmt).into_owned();
        // Go's pessimistic point write folds its row read INTO its lock inside
        // execution (`PointGetExecutor.getAndLock`,
        // `pkg/executor/point_get.go:612-624`): the executor locks the keys its
        // plan names through `TableStorage::lock_keys`, so nothing is locked
        // here before the statement compiles.
        let shape = self.session.statement_read_shape_bound(stmt);
        // Go `executorBuilder.getSnapshotTS`: an INSERT / UPDATE / DELETE,
        // and Go master's materialized view merge and delta apply
        // (`inMViewDeltaMergeStmt`, `inMViewCompleteDeltaApplyStmt`), read at
        // the statement's for-update timestamp; any other write (SET,
        // DDL-adjacent statements) at its read timestamp.
        // Go `ResetContextOfStmt` classifies an EXECUTE by its prepared
        // statement (`InUpdateStmt` / `InDeleteStmt` / `InInsertStmt`).
        let is_dml = matches!(
            self.session.execute_target(stmt),
            Stmt::Dml(dml) if matches!(
                dml.as_ref(),
                tidb_ast::DmlStmt::Insert(_) | tidb_ast::DmlStmt::Update(_) | tidb_ast::DmlStmt::Delete(_)
            )
        ) || matches!(
            stmt,
            Stmt::Admin(admin) if matches!(admin.as_ref(), tidb_ast::AdminStmt::RefreshMaterializedViewImplement(_))
        );
        // Go `ExecuteStmt` compiles the statement once; its
        // `handlePessimisticLockError` re-executes the compiled plan.
        self.session.forget_exec_stmt();
        let attempt = self.with_prelocked_statement(
            shape,
            &resource_group,
            is_dml,
            move |session| match match session.take_retry_exec_stmt() {
                Some(kept) => session.exec_compiled_dml_retry(kept, stmt, &owned),
                _ => session.exec_statement_parsed(stmt.clone(), &owned),
            }
            .map_err(MysqlError::from)?
            {
                StmtOutput::Affected(count) => Ok(count),
                StmtOutput::Done(_) => Ok(0),
                StmtOutput::Rows { .. } => Err(MysqlError::unknown(
                    "a write statement unexpectedly produced rows",
                )),
            },
        );
        let affected_rows = attempt?;
        self.session.add_statement_read_keys(affected_rows);
        Ok((affected_rows, self.session.statement_insert_id()))
    }
}

impl<'s> ClusterServerSession<'s> {

    /// The statement lifecycle proper; see
    /// [`StatementLifecycle::with_bound_statement`].
    fn with_bound_statement<T>(
        &mut self,
        shape: StatementReadShape,
        resource_group: &str,
        notify_executor_breakpoint: bool,
        is_dml: bool,
        run: impl FnMut(&mut Session) -> Result<T, MysqlError>,
    ) -> Result<T, MysqlError> {
        self.lifecycle().with_bound_statement(
            shape,
            resource_group,
            notify_executor_breakpoint,
            is_dml,
            run,
        )
    }

    fn begin_read_statement(
        &mut self,
        shape: StatementReadShape,
        resource_group: &str,
    ) -> Result<ReadStatement, MysqlError> {
        self.lifecycle().begin_read_statement(shape, resource_group)
    }

    fn end_read_statement(
        &mut self,
        statement: ReadStatement,
        success: bool,
    ) -> Result<(), MysqlError> {
        self.lifecycle().end_read_statement(statement, success)
    }

    /// Ends the explicit transaction by publishing its buffer; see
    /// [`StatementLifecycle::commit_explicit`].
    fn commit_explicit(&mut self) -> Result<(), MysqlError> {
        // Go: the statement that ends a transaction which read a masked
        // column starts with `SetRedactTxnDiagnostics()`, and its execution
        // error (the commit's) is `RedactExecError`'s. The flag is read
        // before the commit ends the transaction.
        let redact = self
            .session
            .txn_ctx
            .as_ref()
            .is_some_and(|txn| txn.redact_diagnostics.load(std::sync::atomic::Ordering::Acquire));
        self.lifecycle()
            .commit_explicit()
            .map_err(|error| if redact { redact_query_error(error) } else { error })
    }

    /// [`StatementLifecycle::may_retry_autocommit_statement`], for the tests
    /// that pin Go's retryable-error allowlist.
    #[cfg(test)]
    fn may_retry_autocommit_statement(&mut self, error: &MysqlError, retried: u32, could_retry: bool) -> bool {
        self.lifecycle().may_retry_autocommit_statement(error, retried, could_retry)
    }

    /// Drops the explicit transaction without publishing anything; see
    /// [`StatementLifecycle::discard_explicit`].
    fn discard_explicit(&mut self) -> Result<(), MysqlError> {
        self.lifecycle().discard_explicit()
    }

    /// Publishes the transaction a statement ended from the INSIDE (`SET
    /// autocommit = 1`); see [`StatementLifecycle::commit_if_session_left_transaction`].
    fn commit_if_session_left_transaction(&mut self) -> Result<(), MysqlError> {
        self.lifecycle().commit_if_session_left_transaction()
    }

}

impl<'s> ClusterServerSession<'s> {
    /// Go `TiDBContext.ExecuteStmt` (`pkg/server/driver_tidb.go:376`): every
    /// error `session.ExecuteStmt` returns is appended to the statement
    /// context as an `Error`-level warning, which `SHOW WARNINGS`, `SHOW
    /// ERRORS`, `@@warning_count` and `@@error_count` then report. The
    /// session's own statement pipeline files the errors it raises; this is
    /// the door for the steps this node runs outside it (COMMIT's prewrite,
    /// the locking read's lock). A row the session already filed for the
    /// same error is not filed twice.
    fn record_statement_failure(&mut self, error: MysqlError) -> MysqlError {
        self.session.close_context_of_prepared_stmt();
        self.session
            .record_ddl_failure(error.code, error.message.clone(), error.identity);
        error
    }

    /// The prepared BEGIN, COMMIT or ROLLBACK an EXECUTE runs: Go runs its
    /// `SimpleExec` (`isEndTxnStmt` resolves it the same way).
    fn executed_transaction_control(&mut self, stmt: &Stmt) -> Result<Option<(String, Stmt)>, MysqlError> {
        let Stmt::Session(statement) = stmt else {
            return Ok(None);
        };
        let tidb_ast::SessionStmt::Execute { name, .. } = statement.as_ref() else {
            return Ok(None);
        };
        let Some(prepared) = self
            .session
            .prepared_statements
            .get(name)
            .filter(|prepared| classify_transaction_control_stmt(prepared.ast.statement()).is_some())
            .map(|prepared| (prepared.ast.sql().to_owned(), prepared.ast.statement().clone()))
        else {
            return Ok(None);
        };
        // Read-only mode asks about the EXECUTE, not what it runs.
        self.session
            .validate_statement_read_only_mode(stmt)
            .map_err(MysqlError::from)?;
        if let Some(reason) = self.session.executed_uncacheable_reason(stmt) {
            self.session.warn_skip_prepared_plan_cache(&reason);
        }
        Ok(Some(prepared))
    }

    fn control_transaction_parsed_inner(
        &mut self,
        sql: &str,
        stmt: &Stmt,
    ) -> Result<Option<bool>, MysqlError> {
        let control = match stmt {
            Stmt::Session(statement) => match statement.as_ref() {
                tidb_ast::SessionStmt::Begin(begin) if begin.as_of.is_some() => {
                    Some(TransactionControl::Begin { mode: begin.mode })
                }
                _ => classify_transaction_control_stmt(stmt),
            },
            _ => classify_transaction_control_stmt(stmt),
        };
        if control.is_some() {
            // Go `TiDBContext.checkSandBoxMode` gates every statement of a
            // session admitted with an expired password, BEGIN included.
            self
                .session
                .check_sandbox_mode(sql)
                .map_err(MysqlError::from)?;
            self.session
                .validate_statement_read_only_mode(stmt)
                .map_err(MysqlError::from)?;
            self.session.restore_statement_variables();
        }
        // Go `ExecStmt.handleNoDelayExecutor` -> `SimpleExec.Next`: the
        // statement's own work. The commit a COMMIT or ROLLBACK leaves to
        // `runStmt`'s `finishStmt` runs after it (`session.CommitTxn`).
        let mut simple_exec = control.is_some().then(SimpleExecRegions::begin);
        // Refused BEFORE the driver session is touched, which is the whole
        // point: `Session::control_transaction` sets `in_transaction` for any
        // BEGIN spelling, so honoring the refusal afterwards would leave the
        // session inside a transaction that this node never opened -- no
        // `self.node.txn.explicit()`, so every following statement reads at a fresh
        // timestamp, its writes stay in the buffer, and its COMMIT publishes
        // without a conflict check. The read-only node already refuses here
        // (`real_tikv_node`); this one used to fall through an empty arm.
        if let Some(TransactionControl::Unsupported(feature)) = control {
            return Err(MysqlError::unknown(format!(
                "{feature} is not supported yet"
            )));
        }
        // Go builds a fresh `TxnCtx` at every transaction boundary, and its
        // GLOBAL temporary rows never reach a commit (`temporaryTableKVFilter`
        // strips their keys), so a COMMIT or ROLLBACK starts this session's
        // transaction-scoped state over. A BEGIN does so at its own `NewTxn`,
        // after the checks that may refuse it
        // (`Session::control_transaction_stmt`).
        // Go `ExecuteStmt`: a statement of a transaction that read a masked
        // column starts with `SetRedactTxnDiagnostics()`, so its errors --
        // BEGIN's implicit commit, COMMIT's -- are redacted. Read before the
        // statement ends the transaction.
        let txn_redacts = self
            .session
            .txn_ctx
            .as_ref()
            .is_some_and(|txn| txn.redact_diagnostics.load(std::sync::atomic::Ordering::Acquire));
        let redact = move |error: MysqlError| if txn_redacts { redact_query_error(error) } else { error };
        if matches!(
            control,
            Some(TransactionControl::Commit | TransactionControl::Rollback { .. })
        ) {
            self.session.reset_transaction_scope();
        }
        // Go `SimpleExec.Next`: the statement itself, the store half through
        // the session's transaction manager -- `BEGIN`'s implicit commit and
        // activation, `ROLLBACK`'s `RollbackTxn`, the savepoints' membuffer
        // checkpoints.
        if matches!(stmt, Stmt::Session(control) if matches!(&**control, tidb_ast::SessionStmt::Rollback { .. })) {
            tidb_logutil::bg_logger().debug(
                "execute rollback statement",
                &[tidb_log::Field::new("conn", tidb_log::Value::U64(self.session.connection_id()))],
            );
        }
        let state = match self.control_transaction_stmt(stmt) {
            Ok(state) => state,
            Err(error) => {
                // A failed statement that has ended the session's transaction
                // must not leave the store transaction for the next
                // statement's `commit_if_session_left_transaction` to publish.
                if self.node.txn.explicit().is_some() && !self.session.in_transaction() {
                    self.discard_explicit()?;
                }
                // Every transaction statement is a `SimpleExec`, without
                // result columns.
                self.session.in_no_delay_executor = true;
                let error = self.lifecycle().abort_txn_of_lazy_uniqueness_check(error);
                return Err(redact(error));
            }
        };
        let Some(in_transaction) = state else {
            return Ok(None);
        };
        // Go `runStmt` counts the statement in the transaction it leaves the
        // session in (a BEGIN in the one it opened), before `finishStmt`
        // commits.
        self.session.count_txn_statement(
            matches!(control, Some(TransactionControl::Begin { .. })) || self.node.txn.explicit().is_none(),
        );
        match control {
            Some(TransactionControl::Commit) => {
                // Go `allowInReadOnlyMode` (`CommitStmt` case): reject a
                // non-read-only commit under global read-only mode and roll
                // back the transaction.
                if self.node.txn.has_pending_writes() && self.session.is_restricted_by_read_only_mode() {
                    drop(simple_exec.take());
                    let _ = self.discard_explicit();
                    self.session.refresh_process_status();
                    return Err(
                        tidb_terror::MysqlError::from_terror(&tidb_plannererrors::ERR_SQLIN_READ_ONLY_MODE),
                    );
                }
                // Go `executeCommit` only leaves the transaction; `finishStmt`
                // then commits it under `session.CommitTxn`, and
                // `doCommitWithRetry` opens its region only over a valid
                // transaction.
                drop(simple_exec.take());
                let _commit_txn = CommitTxnRegions::begin(self.node.txn.explicit().is_some());
                // Go `finishStmt`: a COMMIT's commit failure is annotated
                // with the statement before it.
                let previous = self.session.vars().prev_stmt_text.as_deref().unwrap_or_default().to_owned();
                self.commit_explicit()
                    .map_err(|error| redact(error).annotate(&format!("previous statement: {previous}")))?;
            }
            Some(TransactionControl::Rollback) => {
                // Go `executeRollback` rolled the transaction back in the
                // `SimpleExec`; `finishStmt`'s `CommitTxn` then finds no
                // valid transaction.
                drop(simple_exec.take());
                let _commit_txn = CommitTxnRegions::begin(false);
            }
            _ => {}
        }
        drop(simple_exec);
        // The control path bypasses the ordinary statement pipeline's finish
        // publish, so the process row still carried the previous statement's
        // status (`in transaction; autocommit` after a `ROLLBACK`). Refresh it
        // from the live session state, Go's OK-packet status word.
        self.session.refresh_process_status();
        Ok(Some(in_transaction))
    }

    fn execute_ordinary_write_parsed(
        &mut self,
        sql: &str,
        stmt: &Stmt,
    ) -> Result<WriteOutcome, MysqlError> {
        let (affected_rows, last_insert_id) = self.run_ordinary_write(sql, stmt)?;
        Ok(WriteOutcome {
            affected_rows,
            last_insert_id,
        })
    }


    fn observe_routed_write(
        &mut self,
        sql: &str,
        stmt: &Stmt,
        execute: impl FnOnce(&mut Self) -> Result<WriteOutcome, MysqlError>,
    ) -> Result<WriteOutcome, MysqlError> {
        self.observe_routed_statement(sql, stmt, false, execute)
    }

    /// [`Self::observe_routed_write`]; `file_transfer` is the part after Go
    /// `ExecuteStmt` returned, which `handleFileTransInConn` runs.
    fn observe_routed_statement(
        &mut self,
        sql: &str,
        stmt: &Stmt,
        file_transfer: bool,
        execute: impl FnOnce(&mut Self) -> Result<WriteOutcome, MysqlError>,
    ) -> Result<WriteOutcome, MysqlError> {
        self.session.begin_routed_statement_observation(sql, stmt);
        self.session.observe_precompiled_privilege_tables();
        let result = execute(self);
        if result.is_ok() {
            // Go `handleNoDelayExecutor`'s `TryNewCacheChunk`.
            self.session.mark_result_write_alloc();
        }
        let after_execute_stmt = file_transfer || self.session.stmt_ctx_shared.reading_rows();
        self.session.finish_routed_statement_observation_with_error(
            result.is_ok(),
            result.as_ref().map_or(0, |outcome| outcome.affected_rows),
            result
                .as_ref()
                .err()
                .map(|error| crate::session_log::StatementFailure { after_execute_stmt, ..error.into() }),
        );
        result
    }

    /// Go `TraceExec` (`tidb_executor::trace::trace_exec_next`) on this
    /// connection: the wrapped statement runs through its normal route
    /// (write or result set), then the spans of that run answer. TRACE is
    /// the statement observed; its child's observation nests in it.
    fn execute_trace(
        mut self,
        sql: &str,
        stmt: &Stmt,
    ) -> Result<QueryResult<'s>, MysqlError> {
        let trace = trace_of(stmt);
        // Go `Compile`'s errors, which `TiDBContext.ExecuteStmt` files.
        if let Err(error) = tidb_executor::trace::check(trace, &*self.session) {
            let error = MysqlError::from(error);
            self.session.log_compile_failure(sql, &(&error).into());
            self.session.record_ddl_failure(error.code, error.message.clone(), error.identity);
            return Err(error);
        }
        tidb_executor::trace::refuse_trace_plan(trace).map_err(MysqlError::unknown)?;
        // Go writeChunks allocates the TraceExec record set's chunk before
        // Next calls executeChild. The materialized row builder must reserve
        // those columns before any of the child's executors can take them.
        self.session.reset_chunk_allocator();
        let _ = self.session.statement_context(false);
        let columns = tidb_executor::trace::result_columns(&trace.format)
            .map_err(MysqlError::unknown)?;
        let field_types: Vec<_> = columns.iter().map(|(_, field)| field.clone()).collect();
        let chunk = self.session.result_write_chunk_for(&field_types);
        let nested = std::mem::replace(&mut self.session.nested_chunk_alloc, true);
        // Go drainRecordSet takes rs.NewChunk(nil), even when the outer
        // TRACE is being written by a connection.
        let writes = std::mem::replace(&mut self.session.connection_writes_results, false);
        let alloc_failed = self.session.chunk_alloc_failed;
        self.session.begin_routed_statement_observation(sql, stmt);
        let traced = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            tidb_executor::trace::trace_exec_next(&mut self.reborrow(), trace)
        }));
        self.session.forget_traced_statement();
        self.session.finish_routed_statement_observation_with_error(matches!(&traced, Ok(Ok(_))), 0, None);
        self.session.nested_chunk_alloc = nested;
        self.session.connection_writes_results = writes;
        // A child error becomes a trace event, not a failed client command.
        self.session.chunk_alloc_failed = alloc_failed;
        let (columns, result_rows) = match traced {
            Ok(rendered) => rendered.map_err(MysqlError::unknown)?,
            Err(panic) => std::panic::resume_unwind(panic),
        };
        let columns = crate::domain::pipeline_session::select_fields(&columns);
        // Go `recordSet.Next` counts TRACE's own rows over those of the
        // statement it ran.
        tidb_executor::record_set::RecordSetSession::set_found_rows(&mut *self.session, result_rows.len() as u64);
        Ok(QueryResult::new(Box::new(
            crate::domain::pipeline_session::MaterializedResultSetSource::new(columns, result_rows)
                .with_write_chunk(chunk),
        )))
    }

    /// The executor this node runs a compiled statement with: the job-running
    /// DDL and the statistics executors are the node's; everything else is
    /// the session's own statement path ([`StatementRoute::Ordinary`]).
    fn route_for(
        &mut self,
        stmt: &tidb_ast::Stmt,
        executor: &CompiledExecutor,
    ) -> Result<StatementRoute, MysqlError> {
        // The BDR role lives in the cluster's meta key; the session answers
        // from the store this node installed. Without one, answering from
        // the node's own catalog would report or set a role no other node
        // sees.
        if matches!(stmt, Stmt::Admin(admin) if matches!(
            admin.as_ref(),
            tidb_ast::AdminStmt::SetBdrRole(_)
                | tidb_ast::AdminStmt::UnsetBdrRole
                | tidb_ast::AdminStmt::ShowBdrRole
        )) && !self.session.has_bdr_role_store()
        {
            return Err(MysqlError::unknown(
                "ADMIN SET/UNSET/SHOW BDR ROLE needs this node's TiKV meta store",
            ));
        }
        match executor {
            // Go `SimpleExec.Next` switches on the statement node.
            CompiledExecutor::Simple(planned) => {
                if let Stmt::Admin(admin) = planned.as_ref() {
                    match admin.as_ref() {
                        tidb_ast::AdminStmt::RefreshStats(refresh) => {
                            return Ok(StatementRoute::RefreshStats(refresh.clone(), planned.restore()));
                        }
                        tidb_ast::AdminStmt::Flush(flush) => {
                            if let tidb_ast::FlushStmtType::StatsDelta { objects, cluster } = &flush.target {
                                return Ok(StatementRoute::FlushStatsDelta {
                                    objects: objects.clone(),
                                    cluster: *cluster,
                                    sql: planned.restore(),
                                });
                            }
                        }
                        _ => {}
                    }
                }
                if let Some(physical_ids) =
                    self.session.drop_stats_ids(stmt).map_err(MysqlError::from)?
                {
                    return Ok(StatementRoute::DropStats(physical_ids));
                }
                Ok(StatementRoute::Ordinary)
            }
            CompiledExecutor::LoadStats => Ok(StatementRoute::LoadStats),
            CompiledExecutor::Analyze(plan, build_ctx) => Ok(StatementRoute::Analyze(plan.clone(), build_ctx.clone())),
            CompiledExecutor::StatsLock => {
                // Go's preprocessor resolves the named tables.
                if let Stmt::Admin(admin) = stmt {
                    if let tidb_ast::AdminStmt::LockStats(lock) | tidb_ast::AdminStmt::UnlockStats(lock) = &**admin {
                        for table in &lock.tables {
                            self.session.require_table_exists(&table.name).map_err(MysqlError::from)?;
                        }
                    }
                }
                match prepare_cluster_stats_lock_parsed(
                    stmt,
                    self.session.current_database(),
                ) {
                    Ok(Some(statement)) => Ok(StatementRoute::StatsLock(statement)),
                    Ok(None) => Err(MysqlError::unknown(
                        "this node could not lower the statistics lock statement",
                    )),
                    Err(refusal) => Err(
                        tidb_stats_handle_lockstats::cluster_stats_lock::cluster_stats_lock_error(refusal),
                    ),
                }
            }
            // Go `DDLExec.Next`: a statement the session's `DDLExec` answers
            // returns before `NewTxnInStmt`; every other DDL commits the open
            // transaction first and then meets the DDL executor's checks
            // ([`Self::run_ddl_exec`]).
            CompiledExecutor::Ddl => match stmt {
                Stmt::Ddl(ddl) => match self.session.ddl_exec_next(ddl) {
                    tidb_executor::ddl_exec::DdlExecNext::Job
                    | tidb_executor::ddl_exec::DdlExecNext::DropTableJob { .. } => {
                        Ok(StatementRoute::DdlExec)
                    }
                    _ => Ok(StatementRoute::SessionDdl),
                },
                _ => Ok(StatementRoute::DdlExec),
            },
            // Go `reloadClusterBindings`: "broadcast the reload bindings
            // command to the entire cluster, including the current node
            // itself."
            CompiledExecutor::ReloadClusterBindings => {
                Ok(StatementRoute::Broadcast("ADMIN RELOAD BINDINGS".to_owned()))
            }
            CompiledExecutor::Other => Ok(StatementRoute::Ordinary),
        }
    }

    /// Go `ExecStmt.handleNoDelayExecutor` for an account statement's
    /// `Simple` plan, which `Compile` has checked
    /// ([`Self::compile`]): where Go's executor calls `NewTxnInStmt`
    /// (`GrantExec`, `RevokeExec`, `SimpleExec.autoNewTxn`) the node commits
    /// the open transaction first, then the session runs the executor over
    /// the domain's privilege tables (`Session::with_account_service`). SET
    /// PASSWORD and SET DEFAULT ROLE leave the transaction open.
    // Ordinary writes need no space for this executor's temporaries.
    #[inline(never)]
    fn run_account_executor(
        &mut self,
        sql: &str,
        stmt: &Stmt,
    ) -> Result<WriteOutcome, MysqlError> {
        if Session::simple_exec_new_txn_in_stmt(stmt) {
            // `GrantExec` checks its table first: a GRANT refused there does
            // not commit the open transaction.
            if let Stmt::Admin(admin) = stmt {
                if let tidb_ast::AdminStmt::Grant(grant) = &**admin {
                    tidb_executor::simple::account::AccountExec::check_grant_table_level(&*self.session, grant)
                        .map_err(MysqlError::from)?;
                }
            }
            self.new_txn_in_stmt()?;
            self.record_new_txn_in_stmt();
        }
        self
            .session
            .exec_statement_parsed(stmt.clone(), sql)
            .map_err(MysqlError::from)?;
        // Go answers an account statement with an OK packet carrying no rows,
        // whether it changed anything or was an `IF [NOT] EXISTS` no-op.
        Ok(WriteOutcome {
            affected_rows: 0,
            last_insert_id: 0,
        })
    }

    /// Runs a statement whose stored-state change takes a route of its own
    /// (Go's DDL, account, `SET GLOBAL`, ANALYZE and statistics executors), and
    /// answers `None` for an ordinary statement. Both the write door and the
    /// result-set door come through here, so what a routed statement does
    /// cannot depend on which answer shape it would otherwise have taken.
    // Ordinary writes need no space for this executor's temporaries.
    #[inline(never)]
    fn run_routed_statement(
        &mut self,
        route: StatementRoute,
        sql: &str,
        stmt: &Stmt,
    ) -> Result<Option<WriteOutcome>, MysqlError> {
        let outcome = match route {
            // Go's DDL returns once this domain has loaded the new schema,
            // so the issuing session sees it at once, not at its next
            // statement.
            StatementRoute::DdlExec => {
                // Go `ExecuteStmt`: a statement of a transaction that read a
                // masked column (the DDL's implicit commit ends it) starts
                // with `SetRedactTxnDiagnostics()`.
                let txn_redacts = self
                    .session
                    .txn_ctx
                    .as_ref()
                    .is_some_and(|txn| txn.redact_diagnostics.load(std::sync::atomic::Ordering::Acquire));
                self.observe_routed_write(sql, stmt, |node| node.run_ddl_exec(sql, stmt))
                    .map_err(|error| if txn_redacts { redact_query_error(error) } else { error })
                    .inspect(|_| self.rebuild_catalog_if_stale())
            }
            StatementRoute::SessionDdl => {
                self.observe_routed_write(sql, stmt, |node| node.run_session_ddl(sql, stmt))
            }
            StatementRoute::Analyze(plan, build_ctx) => {
                self.observe_routed_write(sql, stmt, |node| node.run_analyze(&plan, build_ctx.as_ref().map(|ctx| &ctx.0)))
            }
            // Go `LoadStatsExec` records the path and the connection reads the
            // file from the client; a session's own reader is that transfer.
            StatementRoute::LoadStats => {
                let path = prepare_cluster_load_stats_parsed(stmt)
                    .map(|statement| statement.path)
                    .unwrap_or_default();
                self.observe_routed_statement(sql, stmt, true, |node| {
                    let data = node.session.read_client_local_file(&path).map_err(MysqlError::from)?;
                    node.run_load_stats(&data)
                })
            }
            StatementRoute::FlushStatsDelta { objects, cluster, sql: restored } => {
                self.observe_routed_write(sql, stmt, |node| node.run_flush_stats_delta(&objects, cluster, &restored))
            }
            StatementRoute::StatsLock(statement) => {
                self.observe_routed_write(sql, stmt, |node| node.run_stats_lock(&statement))
            }
            StatementRoute::DropStats(physical_ids) => {
                self.observe_routed_write(sql, stmt, |node| node.run_drop_stats(&physical_ids))
            }
            StatementRoute::RefreshStats(refresh, restored) => {
                self.observe_routed_write(sql, stmt, |node| node.run_refresh_stats(&refresh, &restored))
            }
            StatementRoute::Broadcast(query) => {
                self.observe_routed_write(sql, stmt, |node| node.run_broadcast(&query))
            }
            StatementRoute::Ordinary => return Ok(None),
        };
        outcome.map(Some)
    }

    /// The services [`Domain::attach_connection`] installed on
    /// this connection's session.
    fn domain_services(&self) -> &crate::domain_services::DomainServices {
        self
            .session
            .domain_services()
            .expect("attach_connection installs the domain's services")
    }

    /// Go `sessiontxn.NewTxnInStmt` (`executor/ddl.go:151`, `simple.go:153`,
    /// `grant.go:144`, `revoke.go:71`): a DDL, account or ANALYZE statement
    /// runs under a session transaction opened at a fresh TSO, and the
    /// autocommit `CommitTxn` that ends the statement records it as
    /// `@@tidb_last_txn_info` (start only: nothing was written through it).
    /// `@@tidb_current_ts` is 0 again by the next statement, as in Go.
    pub(super) fn record_new_txn_in_stmt(&mut self) -> Option<u64> {
        // Go `NewTxn` commits the transaction still open, which ran nothing.
        if let Some(created) = self.node.new_txn_in_stmt.replace(std::time::Instant::now()) {
            crate::txn_manager::record_new_txn_in_stmt_commit(&self.session, 0, created);
        }
        let start_ts = self.node.transactions.fresh_timestamp().ok()?;
        self.session.record_started_txn_info(start_ts);
        Some(start_ts)
    }

    /// Go `autoCommitAfterStmt` of a statement that writes through no session
    /// transaction of its own: outside a transaction, the one its
    /// `NewTxnInStmt` opened commits, or is rolled back with the failure.
    fn auto_commit_after_stmt<T>(
        &mut self,
        run: impl FnOnce(&mut Self) -> Result<T, MysqlError>,
    ) -> Result<T, MysqlError> {
        let created = std::time::Instant::now();
        self.node.new_txn_in_stmt = None;
        let result = run(self);
        let opened = self.node.new_txn_in_stmt.take();
        match (&result, opened) {
            (Ok(_), Some(created)) => {
                crate::txn_manager::record_new_txn_in_stmt_commit(&self.session, 1, created);
            }
            (Ok(_), None) => {}
            (Err(_), opened) => {
                if opened.is_some() || self.runs_in_own_transaction() {
                    // Go `NewTxn` asks for an optimistic transaction.
                    self.node
                        .txn
                        .record_autocommit_abort(&self.session, false, opened.unwrap_or(created));
                }
            }
        }
        result
    }

    /// Whether the running statement is outside the session's transaction (Go
    /// `!sessVars.InTxn()`).
    fn runs_in_own_transaction(&self) -> bool {
        self.node.txn.explicit().is_none() && !self.session.in_transaction() && self.session.is_autocommit()
    }

    /// Go `preSplitAndScatterTable` after CREATE TABLE, on a node whose
    /// `split-table` is on (Go `EnableSplitTableRegion`).
    fn pre_split_created_tables(&mut self, created: &[i64]) {
        if created.is_empty() {
            return;
        }
        let regions = self.session.region_store();
        let scatter_scope = self
            .session
            .vars()
            .scatter_region().to_owned();
        let session_zone = self.session.vars().session_time_zone();
        let timeout = self.session.vars().split_region_timeout();
        let loaded = self.node.catalog.get_latest();
        for id in created {
            let found = loaded.table_info_by_id(*id);
            if let Some(table) = found {
                tidb_ddl::pre_split::pre_split_and_scatter_table(
                    &regions,
                    &table.read(),
                    &scatter_scope,
                    &session_zone,
                    timeout,
                );
            }
        }
    }

}

/// Go `session.Session`'s reads of the last statement a server connection
/// ran, which the driver's `QueryCtx` answers the wire with.
impl Session {
    /// Go `session.AffectedRows`: the OK packet's count.
    pub fn affected_rows(&self) -> u64 {
        self.node().ok_packet.affected_rows
    }

    /// Go `session.LastInsertID`: the OK packet's id, not `LAST_INSERT_ID()`
    /// ([`Session::last_insert_id`]).
    pub fn statement_last_insert_id(&self) -> u64 {
        self.node().ok_packet.last_insert_id
    }

    /// Go `ctx.Value(LoadDataVarKey)` / `ctx.Value(LoadStatsVarKey)`: the
    /// client-local path the last statement parked.
    pub fn local_infile_request(&self) -> Option<String> {
        self.node()
            .parked_local_infile
            .as_ref()
            .map(|parked| parked.path.clone())
    }
}

/// Go `DDLExec` over this connection: the session's DDL state and the store
/// steps the node takes for it.
impl tidb_executor::ddl_exec::DdlExec for ClusterServerSession<'_> {
    fn clear_ddl_job_in_queue(&mut self) {
        self.session
            .process_plan_info
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .is_ddl_job_in_queue = false;
    }

    /// Go `DDLExec.toErr` over `DDLExec.Next`'s error path.
    fn ddl_to_err(&mut self, error: MysqlError, start_ts: tidb_executor::ddl_exec::StartTsFuture, stmt_schema_ver: i64) -> MysqlError {
        let in_queue = self
            .session
            .process_plan_info
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .is_ddl_job_in_queue;
        let table_not_exists = error.identity == Some(tidb_infoschema::infoschema_errors::ERR_TABLE_NOT_EXISTS.identity());
        if in_queue && !table_not_exists {
            return error;
        }
        // Go `e.Ctx().Txn(true)`'s start timestamp.
        let start_ts = match start_ts() {
            Ok(ts) => ts,
            Err(active_error) => {
                tidb_logutil::bg_logger().error(
                    "active txn failed",
                    &[tidb_log::Field::new("error", tidb_log::Value::Str(active_error))],
                );
                return error;
            }
        };
        let Some(checker) = self.commit_hooks().schema_lease_checker(&[]) else {
            return error;
        };
        match checker.check_schema_ver(start_ts, stmt_schema_ver) {
            Err(schema_info_err) => tidb_terror::MysqlError::from_terror(&schema_info_err.error),
            Ok(()) => error,
        }
    }

    fn run_set_tiflash_replica(
        &mut self,
        sql: &str,
        parsed: &Stmt,
        schema: &str,
        table: &str,
        count: u64,
        labels: &[String],
    ) -> Result<Option<i64>, tidb_driver_error::DriverError> {
        let service = Arc::clone(&self.domain_services().ddl);
        tidb_executor::ddl_exec::DdlExecSession::run_set_tiflash_replica(&mut *self.session, 
            sql,
            parsed,
            schema,
            table,
            count,
            labels,
            service.as_ref(),
        )
    }

    fn run_create_view(
        &mut self,
        sql: &str,
        parsed: &Stmt,
        schema: &str,
        name: &str,
        or_replace: bool,
        info: &tidb_model::TableInfo,
    ) -> Result<Option<i64>, tidb_driver_error::DriverError> {
        let service = Arc::clone(&self.domain_services().ddl);
        tidb_executor::ddl_exec::DdlExecSession::run_create_view(&mut *self.session, 
            sql,
            parsed,
            schema,
            name,
            or_replace,
            info,
            service.as_ref(),
        )
    }

    fn run_ddl_job_wrapper(
        &mut self,
        sql: &str,
        parsed: &Stmt,
        job: tidb_ddl::JobWrapper,
    ) -> Result<Option<i64>, tidb_driver_error::DriverError> {
        let service = Arc::clone(&self.domain_services().ddl);
        tidb_executor::ddl_exec::DdlExecSession::run_ddl_job_wrapper(&mut *self.session, sql, parsed, job, service.as_ref())
    }

    fn begin_ddl_statement(&mut self, parsed: &Stmt) -> Result<(), tidb_driver_error::DriverError> {
        self.session.begin_ddl_statement(parsed)
    }

    fn refuse_local_temporary_lock_targets(
        &self,
        tables: &[tidb_ast::NamePath],
        statement: &str,
    ) -> Result<(), tidb_driver_error::DriverError> {
        self.session.refuse_local_temporary_lock_targets(tables, statement)
    }

    fn drop_table_job(
        &self,
        ddl: &tidb_ast::DdlStmt,
    ) -> Option<(tidb_ast::DropTableStmt, Vec<tidb_ast::NamePath>)> {
        match self.session.ddl_exec_next(ddl) {
            tidb_executor::ddl_exec::DdlExecNext::DropTableJob { persistent, local } => {
                Some((persistent, local))
            }
            _ => None,
        }
    }

    fn ddl_statement_context(&self) -> tidb_sessionctx::StmtContext {
        self.session.ddl_statement_context()
    }

    fn current_database(&self) -> &str {
        self.session.current_database()
    }

    fn session_vars(&self) -> &tidb_variable::SessionVars {
        self.session.vars()
    }

    fn ddl_target_checks(&mut self, stmt: &Stmt) -> Result<(), tidb_driver_error::DriverError> {
        self.session.ddl_target_checks(stmt)
    }


    fn require_table_exists(&mut self, path: &[tidb_ast::Name]) -> Result<(), tidb_driver_error::DriverError> {
        self.session.require_table_exists(path)
    }

    fn begin_routed_statement_warnings(&mut self) {
        self.session.begin_routed_statement_warnings();
    }

    fn drain_context_warnings(&mut self, ctx: &tidb_sessionctx::StmtContext) {
        self.session.drain_context_warnings(ctx);
    }

    fn drop_local_temporary_tables(
        &mut self,
        names: &[tidb_ast::NamePath],
    ) -> Result<(), tidb_driver_error::DriverError> {
        self.session.drop_local_temporary_tables(names)
    }

    fn sql_killer(&self) -> Arc<tidb_sqlkiller::SqlKiller> {
        self.session.sql_killer()
    }

    fn append_warning(
        &mut self,
        level: tidb_context::WarningLevel,
        code: u16,
        message: String,
    ) {
        self.session.append_warning(level, code, message);
    }

    fn set_statement_message(&mut self, message: String) {
        self.session.set_statement_message(message);
    }

    fn validate_snapshot_write(&self, stmt: &Stmt) -> Result<(), tidb_driver_error::DriverError> {
        tidb_executor::adapter::check_no_delay_snapshot_writes(&*self.session, stmt)
    }

    fn ddl_preserves_transaction(&self, stmt: &Stmt) -> bool {
        self.session.ddl_preserves_transaction(stmt)
    }

    fn check_local_temporary_ddl(&self, stmt: &Stmt) -> Result<(), tidb_driver_error::DriverError> {
        self.session.check_local_temporary_ddl(stmt)
    }

    fn exec_statement_parsed(
        &mut self,
        stmt: Stmt,
        sql: &str,
    ) -> Result<StmtOutput, tidb_driver_error::DriverError> {
        self.session.exec_statement_parsed(stmt, sql)
    }

    fn statement_insert_id(&self) -> u64 {
        self.session.statement_insert_id()
    }

    fn new_txn_in_stmt(&mut self) -> Result<(), MysqlError> {
        ClusterServerSession::new_txn_in_stmt(self)
    }

    fn new_txn_start_ts(&mut self) -> tidb_executor::ddl_exec::StartTsFuture {
        self.node.transactions.timestamp_future()
    }

    fn record_new_txn_in_stmt(&mut self) {
        ClusterServerSession::record_new_txn_in_stmt(self);
    }

    fn probe_resource_group_job(
        &mut self,
        ddl: &tidb_ast::DdlStmt,
        sql: &str,
    ) -> Result<Option<tidb_ddl::JobWrapper>, MysqlError> {
        let context = self.session.ddl_statement_context().with_ddl_query(sql);
        let resource_group = self.session.current_resource_group().to_owned();
        self.probe_statement(StatementReadShape::Unknown, &resource_group, |session| {
            session
                .cluster_resource_group_job(ddl, &context)
                .map_err(MysqlError::from)
        })
    }

    fn flashback_cluster_job(
        &mut self,
        stmt: &tidb_ast::FlashbackToTimestampStmt,
        sql: &str,
    ) -> Result<tidb_ddl::JobWrapper, MysqlError> {
        self.session
            .process_plan_info
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .is_flashback_cluster = true;
        // Go `executeFlashBackCluster` and `executor.FlashbackCluster`
        // (Go master 872f496b83): refused before any job is submitted.
        if tidb_config_kerneltype::is_next_gen() {
            return Err(tidb_terror::MysqlError::from_terror(
                &tidb_variable::variable_errors::ERR_NOT_SUPPORTED_IN_NEXT_GEN
                    .gen_with_stack_by_args(&["FLASHBACK CLUSTER".into()]),
            ));
        }
        // Check `TO TSO` clause, then the `TO TIMESTAMP` clause.
        let flashback_ts = if stmt.flashback_tso > 0 {
            stmt.flashback_tso
        } else {
            let expr = stmt
                .flashback_ts
                .as_ref()
                .expect("FLASHBACK ... TO TIMESTAMP carries its expression");
            self.session
                .calculate_as_of_ts_expr(expr)
                .map_err(MysqlError::from)?
        };
        // Go `executor.FlashbackCluster`.
        let now_ts = self
            .node
            .transactions
            .fresh_timestamp()
            .map_err(MysqlError::unknown)?;
        let now_ns = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |elapsed| elapsed.as_nanos() as i64);
        let gap = (tikv_client::oracle::extract_physical(now_ts) * 1_000_000 - now_ns).abs();
        if gap > 1_000_000_000 {
            self.session.append_warning(
                tidb_context::WarningLevel::Warning,
                1105,
                format!(
                    "Gap between local time and PD TSO is {}, please check PD/system time",
                    tidb_model::go_duration::format_go_duration(gap)
                ),
            );
        }
        Ok(
            tidb_ddl::cluster_ddl::flashback_cluster::flashback_cluster_job(
                flashback_ts,
                &self.session.ddl_statement_context().with_ddl_query(sql),
            ),
        )
    }

    fn probe_cluster_view(
        &mut self,
        stmt: &Stmt,
    ) -> Result<Option<(String, bool, tidb_model::TableInfo)>, MysqlError> {
        let resource_group = self.session.current_resource_group().to_owned();
        self.probe_statement(StatementReadShape::Unknown, &resource_group, |session| {
            session.resolve_cluster_view(stmt).map_err(MysqlError::from)
        })
    }

    fn published_catalog(&self) -> Arc<SessionExtendedInfoSchema> {
        self.node.catalog.get_latest()
    }

    fn run_executor_statement(
        &mut self,
        sql: &str,
        parsed: &Stmt,
    ) -> Result<Option<i64>, tidb_driver_error::DriverError> {
        let service = Arc::clone(&self.domain_services().ddl);
        tidb_executor::ddl_exec::DdlExecSession::run_executor_statement(&mut *self.session, sql, parsed, service.as_ref())
    }

    fn tiflash_store_count(&self) -> Result<u64, String> {
        self.domain_services().ddl.tiflash_store_count()
    }

    fn pre_split_created_tables(&mut self, created: &[i64]) {
        ClusterServerSession::pre_split_created_tables(self, created);
    }
}

/// Go `QueryCtx`'s steps that run on the store, behind the server's driver
/// for [`Session`].
impl<'s> ClusterServerSession<'s> {
    /// Go `QueryCtx.ExecuteStmt`: runs `stmt`, returning its result set when it
    /// has rows.
    pub fn execute_stmt(
        mut self,
        sql: &str,
        stmt: &Stmt,
    ) -> Result<Option<QueryResult<'s>>, MysqlError> {
        let executed = self.run_statement(sql, stmt, true)?;
        // Go `Explain.renderResultForExplore`'s
        // `LoadPlanReplayerForExplainExplore`, which runs once `Compile` has
        // checked the privileges: the replayer's environment is loaded, then
        // its target SQL is explored.
        if let Some(path) = explore_replayer_file(stmt) {
            let target_sql = tidb_executor::plan_replayer::PlanReplayerLoad::load_plan_replayer_for_explain_explore(&mut self, path)?;
            let explore = Stmt::Admin(tidb_ast::NodeBox::new(tidb_ast::AdminStmt::Explain(Box::new(
                tidb_ast::ExplainStmt {
                    analyze: false,
                    format: String::new(),
                    target: tidb_ast::ExplainTarget::ExploreDigest(target_sql),
                },
            ))));
            return self.execute_stmt(sql, &explore);
        }
        match executed {
            Executed::Done(_) => Ok(None),
            Executed::Query(_execute_stmt) => self.open_query(sql, stmt).map(Some),
            Executed::Trace => self.execute_trace(sql, stmt).map(Some),
        }
    }

    /// Go `session.ExecuteStmt` up to its record set: the statement context,
    /// a LOCAL file request parked, transaction control, `Compile`, and
    /// `runStmt` for a statement that answers no rows -- what is left for
    /// the caller is opening a query's (or a TRACE's) record set.
    /// `record_failure` is Go `TiDBContext.ExecuteStmt` appending the error
    /// to the statement context, which the wire's connection does.
    fn run_statement(
        &mut self,
        sql: &str,
        stmt: &Stmt,
        record_failure: bool,
    ) -> Result<Executed, MysqlError> {
        // Go `PlanBuilder.Build` rejects DDL before reaching a Domain.
        if self.node.domain.is_none() && matches!(stmt, Stmt::Ddl(_)) {
            return Err(MysqlError::unknown("DDL is not supported in cross keyspace session"));
        }
        // Go builds a fresh statement context per statement: the previous
        // statement's counts and any file exchange it left unfinished end here.
        self.node.ok_packet = WriteOutcome::default();
        self.node.txn.events_mut().begin_stmt();
        // Go `PrepareTxnCtx`'s `decideTxnMode`, before the statement plans.
        self.session.decide_autocommit_statement_txn_mode(stmt);
        self.node.parked_local_infile = None;
        self.session.clear_local_infile();
        // Go `LoadDataExec` / `LoadStatsExec`: the statement runs far enough
        // to be admitted, then parks its file request on the session.
        if let Some(path) = self.local_infile_path_parsed(sql, stmt)? {
            // Go `ExecuteStmt`'s `validateStatementReadOnlyInStaleness`
            // refuses the LOAD DATA before its executor asks for the file.
            self.session
                .validate_statement_read_only_in_staleness(stmt)
                .map_err(MysqlError::from)?;
            self.session
                .validate_statement_read_only_mode(stmt)
                .map_err(MysqlError::from)?;
            self.accept_local_infile_parsed(sql, stmt)?;
            self.node.parked_local_infile = Some(ParkedLocalInfile {
                sql: sql.to_owned(),
                stmt: stmt.clone(),
                path,
            });
            return Ok(Executed::Done(WriteOutcome::default()));
        }
        // A text `EXECUTE` of a statement this node runs runs that statement
        // (Go `ExecuteExec` builds the prepared plan as its body).
        if let Some((body_sql, body)) = self.session.prepared_node_body(stmt) {
            let previous = std::mem::replace(&mut self.session.in_prepare, true);
            self.session.routed_uncacheable_reason = self.session.executed_uncacheable_reason(stmt);
            let result = self.run_statement(&body_sql, &body, record_failure);
            self.session.routed_uncacheable_reason = None;
            self.session.in_prepare = previous;
            return result;
        }
        // Go `ExplainExec.getAnalyzeExecToExecutedNoDelay`: `EXPLAIN ANALYZE
        // ALTER TABLE ...`'s `DDLExec` has an empty schema, so it runs in
        // `handleNoDelay` with the DDL's own semantics (the job's query is
        // the whole statement), and the EXPLAIN then renders its plan. It
        // runs inside the EXPLAIN's statement: the EXPLAIN alone is
        // compiled, counted, logged and summarized.
        if let Stmt::Admin(admin) = stmt {
            if let tidb_ast::AdminStmt::Explain(explain) = admin.as_ref() {
                if let Some(target @ Stmt::Ddl(_)) = explain.statement().filter(|_| explain.analyze) {
                    let executed = self
                        .compile(sql, target)
                        .and_then(|compiled| self.run_without_result(compiled, sql, target));
                    if let Err(error) = executed {
                        if record_failure {
                            self.session.record_ddl_failure(error.code, error.message.clone(), error.identity);
                        }
                        return Err(error);
                    }
                }
            }
        }
        // Go `Compile`'s fresh `TelemetryInfo`, for every statement
        // `runStmt` executes -- transaction control included.
        self.session.reset_telemetry_info();
        // Go `ExecuteStmt`'s `onTxnManagerStmtStartOrRetry` runs for every
        // statement: a COMMIT or ROLLBACK starts on the transaction's
        // provider (and warms it up, Go `Compile`) before it ends it. A
        // BEGIN's request is its own.
        if matches!(stmt, Stmt::Session(control)
            if matches!(&**control, tidb_ast::SessionStmt::Commit(_) | tidb_ast::SessionStmt::Rollback { .. }))
        {
            self.lifecycle().on_provider_stmt_start(stmt)?;
        }
        if classify_transaction_control_stmt(stmt).is_some() {
            // Go `ExecuteStmt`'s `PrepareTxnCtx` for every statement: outside
            // a transaction the statement takes the latest schema.
            self.rebuild_catalog_if_stale();
            // Go runs a transaction statement as a `SimpleExec` through
            // `Compile`, `runStmt` and `buildExecutor` before it executes.
            self.session.assert_simple_statement_path();
        }
        let controlled = self.control_transaction_parsed(sql, stmt);
        let ran_control = match &controlled {
            Ok(handled) => handled.is_some(),
            // A transaction statement that failed in its `SimpleExec`.
            Err(_) => classify_transaction_control_stmt(stmt).is_some(),
        };
        if ran_control {
            // Go `Compile` counts the `Simple` plan before `runStmt`.
            self.session.count_stmt_node(stmt);
            // Go `runStmt`'s `updateTelemetryMetric` after `Exec`, and
            // `ExecuteStmt`'s count when it succeeded.
            self.session.update_telemetry_metric();
            // Go `ExecuteStmt`'s deferred `OnStmtEnd`.
            self.node.txn.events_mut().on_stmt_end();
            controlled?;
            self.session.count_executed_statement();
            return Ok(Executed::Done(WriteOutcome::default()));
        }
        // Go's `session.ExecuteStmt` region covers `Compile` and `runStmt`;
        // a query's record set is opened inside it and drained outside.
        let execute_stmt = tidb_tracing::begin_thread_region_scope("session.ExecuteStmt");
        self.session.on_stmt_start(stmt);
        self.lifecycle().on_provider_stmt_start(stmt)?;
        self.begin_statement();
        // A query or a write is compiled, and timed, where it is planned.
        let compile_started =
            (!matches!(stmt, Stmt::Query(_) | Stmt::Dml(_))).then(tidb_goruntime::time::Instant::now);
        let compiled = self.compile(sql, stmt);
        if compiled.is_err() {
            self.session.record_compile_failure_row_count();
        }
        let compiled_here = match (&compiled, compile_started) {
            (
                Ok(CompiledStatement::StoredState(_) | CompiledStatement::Simple | CompiledStatement::AccountSimple),
                Some(started),
            ) => {
                self.session.observe_compile_duration(started.elapsed());
                true
            }
            _ => false,
        };
        // Go `Compile`'s `CountStmtNode` once the plan is built; a query is
        // planned when it is opened, which counts it.
        if matches!(&compiled, Ok(compiled) if !matches!(compiled, CompiledStatement::Query)) {
            self.session.count_stmt_node(stmt);
        }
        let compiled = match compiled {
            Ok(CompiledStatement::Query) => return Ok(Executed::Query(execute_stmt)),
            // Go `TraceExec` runs the statement it wraps and reports its spans.
            Ok(CompiledStatement::Trace) => return Ok(Executed::Trace),
            compiled => compiled,
        };
        let executed = compiled.and_then(|compiled| {
            self.session.set_statement_telemetry_info(stmt);
            self.session.statement_handles.compile_observed = compiled_here;
            let outcome = self.run_without_result(compiled, sql, stmt);
            self.session.statement_handles.compile_observed = false;
            // Go `runStmt`: `updateTelemetryMetric` follows `Exec`, whatever
            // it returned.
            self.session.update_telemetry_metric();
            outcome
        });
        // Go `ExecuteStmt`'s deferred `OnStmtEnd`.
        self.node.txn.events_mut().on_stmt_end();
        match executed {
            Ok(outcome) => {
                self.session.count_executed_statement();
                self.node.ok_packet = outcome;
                Ok(Executed::Done(outcome))
            }
            Err(error) => {
                // Go `TiDBContext.ExecuteStmt` appends the error to the
                // statement context; the data-conversion codes a DML filed as
                // its own warning are not appended twice.
                if record_failure
                    && (matches!(stmt, Stmt::Ddl(_))
                        || !matches!(error.code, 1148 | 1210 | 1264 | 1265 | 1366 | 1406))
                {
                    self.session.record_ddl_failure(
                        error.code,
                        error.message.clone(),
                        error.identity,
                    );
                }
                Err(error)
            }
        }
    }

    /// Finishes the parked statement over the client's file, which it reads
    /// through `file`.
    pub fn finish_local_infile(
        &mut self,
        file: std::sync::Arc<dyn tidb_executor::load_data::LoadDataReaderBuilder>,
    ) -> Result<(), MysqlError> {
        let parked = self.node.parked_local_infile.take().ok_or_else(|| {
            MysqlError::unknown("statement did not request a client-local file")
        })?;
        self.node.ok_packet = self.execute_local_infile_parsed(&parked.sql, &parked.stmt, &parked.path, &file)?;
        Ok(())
    }

    /// Go `handleFileTransInConn` for a client that cannot send files: the
    /// parked statement ends with `error` (`ExecStmt.FinishExecuteStmt`).
    pub fn refuse_local_infile(&mut self, error: MysqlError) -> MysqlError {
        let Some(parked) = self.node.parked_local_infile.take() else {
            return error;
        };
        self.observe_routed_statement(&parked.sql, &parked.stmt, true, |_| Err(error))
            .expect_err("the transfer was refused")
    }

    /// Go `QueryCtx.SetCurrentDB` (`COM_INIT_DB`).
    pub fn select_database(&mut self, name: &str) -> Result<(), MysqlError> {
        self.rebuild_catalog_if_stale();
        self.session.select_database(name).map_err(MysqlError::from)
    }


    /// Go `QueryCtx.Prepare` for any statement the binary protocol prepares.
    pub fn prepare_general(&mut self, sql: &str) -> Result<PreparedGeneral, MysqlError> {
        // Go's PREPARE reports no warning its plan raises; EXECUTE does.
        let _own_fold_warnings = tidb_context::fold_warnings::OwnFoldWarnings::new();
        // Transaction control carries no markers and answers with no columns,
        // so there is nothing to probe -- and probing it would RUN it, which
        // for `ROLLBACK` means publishing the buffer this connection is about
        // to discard. It is applied at EXECUTE, through
        // [`Self::control_transaction`].
        // Go `PrepareStmt`'s `loadCommonGlobalVariablesIfNeeded`.
        self.session
            .load_common_global_variables_if_needed()
            .map_err(MysqlError::from)?;
        let parsed = self.session.parse_and_reset_context_to_prepare(sql).map_err(MysqlError::from)?;
        if classify_transaction_control_stmt(&parsed).is_some() {
            if self.session.vars().enable_prepared_plan_cache() {
                self.session.warn_skip_prepared_plan_cache(tidb_planner::plan_cacheable_checker::NOT_CACHEABLE_STATEMENT);
            }
            return Ok(PreparedGeneral::with_transaction_control(sql, parsed));
        }
        // Go `PrepareExec` plans against the transaction's infoschema
        // (`GetTxnInfoSchema`): the latest schema outside a transaction, so a
        // table another connection created since this one's last statement
        // resolves.
        self.rebuild_catalog_if_stale();
        // The build reads inside the statement, as Go's `PrepareExec` does
        // after `PrepareTxnCtx`: an uncorrelated subquery of a DML is
        // evaluated while `buildInsert` / `buildUpdate` / `buildDelete` run.
        let resource_group = self.session.current_resource_group().to_owned();
        let prepared_ast =
            self.probe_statement(StatementReadShape::Unknown, &resource_group, |session| {
                session
                    .prepare_ast_parsed(sql, parsed.clone())
                    .map_err(MysqlError::from)
            })?;
        let parameter_count = prepared_ast.parameter_count();
        let kind = self.session.statement_kind_parsed(prepared_ast.statement());
        if kind == StmtKind::Write {
            // A prepared DDL is admitted here and executed at EXECUTE, so a
            // refusal -- an unsupported shape, an unsupported column type --
            // is reported at PREPARE, where Go reports it too. Its WARNINGS
            // (a FLUSH STATS_DELTA's missing tables, lowering notes) are
            // Go's execution-time ones: PREPARE shows only its plan-cache
            // note, and EXECUTE routes the statement again.
            let warnings_before = self.session.warnings().len();
            // Go's PREPARE preprocesses and builds the statement; its
            // privileges are EXECUTE's.
            let executor = self
                .session
                .compile_statement_for_prepare(prepared_ast.statement())
                .map_err(MysqlError::from)?;
            self.route_for(prepared_ast.statement(), &executor)?;
            self.session.truncate_warnings(warnings_before);
            // Keep ordinary DML's parsed tree as well.  The MySQL binary
            // protocol prepares YCSB's INSERT/UPDATE/DELETE once and then
            // executes that handle thousands of times; throwing this tree
            // away here would send every execution back through parse and
            // SQL-text binding, defeating the prepared path's fixed-plan
            // work.  Routed schema/account/ANALYZE statements still use their
            // dedicated SQL route at EXECUTE and must not be run through the
            // ordinary statement driver.
            if !matches!(prepared_ast.statement(), tidb_ast::Stmt::Dml(_)) {
                return Ok(PreparedGeneral::with_routed_ast(prepared_ast));
            }
            return Ok(PreparedGeneral::with_prepared_ast(prepared_ast, Vec::new()));
        }
        // Go reports a query's result columns at PREPARE time from the
        // prepared plan schema. It does not execute the query with every
        // marker bound to NULL; doing so can make a large range scan during
        // COM_STMT_PREPARE (and can pin a transaction under autocommit=0).
        // The bound AST carries NULL markers solely for type inference. The
        // plan-only path does not open or drain an executor.
        let probe: Vec<tidb_datatype::Datum> =
            std::iter::repeat_n(tidb_datatype::Datum::Null, parameter_count).collect();
        let bound_probe = prepared_ast.bind(&probe).map_err(MysqlError::from)?;
        let result_columns = match self.session.plan_bound_prepared_columns(bound_probe) {
            Ok(fields) => fields,
            // A variable error (Go's `variable` package) is the statement's
            // own failure and is reported at prepare time.
            Err(error)
                if error.clone().to_mysql_error().identity.is_some_and(|identity| {
                    identity.class() == tidb_terror::TerrorClass::Variable
                }) =>
            {
                return Err(MysqlError::from(error))
            }
            // A query whose metadata cannot be resolved without real values
            // reports none at prepare time, matching the existing wire
            // fallback. Such shapes remain on the ordinary execute path.
            Err(_) => Vec::new(),
        };
        Ok(PreparedGeneral::with_prepared_ast(
            prepared_ast,
            result_columns,
        ))
    }


    /// Go `QueryCtx.ExecuteStmt` of a prepared statement with its parameter
    /// `values`.
    pub fn execute_general(
        mut self,
        statement: &PreparedGeneral,
        values: &[tidb_param::PreparedValue],
    ) -> Result<GeneralExecuteOutcome<'s>, MysqlError> {
        // Go builds a fresh statement context per statement, so the previous
        // statement's counts (`session.AffectedRows`) end here.
        self.node.ok_packet = WriteOutcome::default();
        self.node.txn.events_mut().begin_stmt();
        self.session.restore_statement_variables();
        self.session.reset_plan_cache_tracker();
        // Go `PrepareTxnCtx`'s `decideTxnMode`, before the statement plans.
        match statement.prepared_ast() {
            Some(prepared) => self.session.decide_autocommit_statement_txn_mode(prepared.statement()),
            None => self.session.set_autocommit_pessimistic_statement(false),
        }
        // Go `ExecutePreparedStmt` runs `ExecuteStmt`: `Compile`'s fresh
        // `TelemetryInfo` and `runStmt`'s `updateTelemetryMetric`.
        self.session.reset_telemetry_info();
        if self.session.staleness_requires_read_only() || self.session.is_restricted_by_read_only_mode() {
            self.check_prepared_read_only(statement)?;
        }
        let process_statement = self
            .session
            .retain_process_statement_with_digest(statement.sql(), statement.digest());
        // A `BEGIN` is a `BEGIN` whichever protocol carried it. Run as an
        // ordinary statement it would flip only the driver session's own flag
        // and leave `self.node.txn.explicit()` unopened -- the two pieces of transaction
        // state disagreeing, with every following statement reading at a fresh
        // timestamp and a racing writer never detected. Routed here the state
        // cannot diverge, whoever calls this.
        if statement.template().is_none() {
            // Go executes the prepared node, its values on its markers. Values
            // that do not convert are reported by the lifecycle below.
            let bound;
            let parsed = match statement.transaction_control() {
                Some(retained) => Some(retained),
                None => {
                    let template = statement.routed_ast().map(crate::PreparedAst::statement);
                    bound = self
                        .session
                        .exec_binary_param(template, values)
                        .ok()
                        .zip(template)
                        .and_then(|(params, template)| tidb_executor::bind_statement(template.clone(), &params).ok());
                    bound.as_ref()
                }
            };
            if let Some(parsed) = parsed.filter(|parsed| classify_transaction_control_stmt(parsed).is_some()) {
                self.session.count_stmt_node(parsed);
                self.session.set_binary_prepared_execution(true);
                let result = self.control_transaction_parsed(statement.sql(), parsed);
                self.session.set_binary_prepared_execution(false);
                self.session.update_telemetry_metric();
                result?;
                self.session.count_executed_statement();
                return Ok(GeneralExecuteOutcome::Write(WriteOutcome {
                    affected_rows: 0,
                    last_insert_id: 0,
                }));
            }
            if let Some(parsed) = parsed {
                self.session.set_binary_prepared_execution(true);
                self.session.routed_uncacheable_reason = statement
                    .routed_ast()
                    .and_then(crate::PreparedAst::uncacheable_reason)
                    .map(str::to_owned);
                let result = self.execute_write_parsed(statement.sql(), parsed);
                self.session.routed_uncacheable_reason = None;
                self.session.set_binary_prepared_execution(false);
                if let Some(outcome) = result? {
                    self.node.ok_packet = outcome;
                    return Ok(GeneralExecuteOutcome::Write(outcome));
                }
            }
        }
        // Plan-cache validation must see the current schema before the read
        // policy is declared. Rebuilding only inside the statement lifecycle
        // would let a stale row-handle plan choose MaxTS and then fall back to
        // a newly rebuilt, potentially multi-read plan.
        self.rebuild_catalog_if_stale();
        let schema_version = self
            .session
            .lock_catalog()
            .map_err(MysqlError::from)?
            .schema_version();
        // Bind and classify against the catalog and transaction that this
        // execution will use, not the state preceding the statement refresh.
        let sql = statement.sql();
        let prepared_ast = statement.prepared_ast();
        let snapshot_ts_evaluator = prepared_ast.and_then(crate::PreparedAst::snapshot_ts_evaluator);
        let charset_info = prepared_ast.map(|prepared| prepared.charset_info().clone());
        let schema_unchanged = prepared_ast.is_some_and(|prepared| prepared.schema_version() == schema_version);
        self.session.set_executing_prepared(snapshot_ts_evaluator, charset_info, schema_unchanged);
        let retained = statement.template();
        let (effective_template, binding) = retained.map_or((None, None), |template| {
            let (effective, binding) = self.session.prepared_statement_with_binding(template, |session| {
                session.exec_binary_param(Some(template), values).unwrap_or_default()
            });
            (Some(effective), binding)
        });
        let effective = effective_template.as_deref();
        // Go `Compile` of the EXECUTE counts the prepared statement once its
        // `Optimize` planned it: a cached plan when it binds, a rebuilt one
        // when the compile boundary succeeds (counted once, however many
        // attempts the statement takes).
        let compiles = self.session.successful_compiles();
        // The statement's resource group, resolved once for both its
        // statement count and its context.
        let resource_group = match effective {
            Some(template) => self.session.statement_resource_group(template).into_owned(),
            None => self
                .session
                .statement_resource_group_sql(statement.sql())
                .map_err(MysqlError::from)?,
        };
        let mut stmt_node_count = effective.and_then(|template| {
            // An EXECUTE counts its prepared statement, whose group is its own.
            let same = !matches!(template, Stmt::Session(session) if matches!(&**session, tidb_ast::SessionStmt::Execute { .. }));
            self.session.stmt_node_count_in_group(template, same.then_some(resource_group.as_str()))
        });
        self.prepare_statement_context(
            &resource_group,
            effective.is_some_and(|stmt| matches!(stmt, Stmt::Query(_))),
        )?;
        // Go `ExecuteStmt`: `PrepareTxnCtx`, then `ResetContextOfStmt` once,
        // before `Compile`'s plan-cache lookup.
        let is_write = match effective {
            Some(template) => self.session.statement_kind_parsed(template) == StmtKind::Write,
            None => self.session.statement_kind(&sql).map_err(MysqlError::from)? == StmtKind::Write,
        };
        if let Some(template) = effective {
            if matches!(template, Stmt::Query(_)) {
                // Go `executePlanCacheStmt`'s `ContextWithInitializedExecDetails`
                // with `PlanCacheStmt`'s PREPARE-time NormalizedSQL & SQLDigest.
                self.session.context_with_initialized_exec_details_with_source(statement.source());
                self.session.on_stmt_start(template);
                self.lifecycle().on_provider_stmt_start(template)?;
            } else if is_write {
                // Session finishes its scratch execution inside the durable
                // storage attempt. Retain one observation until commit/retry
                // has completed.
                self.session
                    .begin_prepared_routed_statement_observation_with_source(
                        statement.source(),
                        template,
                        prepared_ast.map(crate::PreparedAst::shared_statement),
                    );
                // Go `ExecuteStmt`'s `onTxnManagerStmtStartOrRetry`, before
                // `Compile`'s plan-cache lookup (whose miss warms the
                // statement's provider up).
                self.session.on_stmt_start(template);
                self.lifecycle().on_provider_stmt_start(template)?;
            }
            self.session.set_binary_prepared_execution(true);
            self.session.reset_context_of_prepared_stmt(
                &sql,
                template,
                prepared_ast.map(crate::PreparedAst::shared_statement),
            );
            self.session.set_binary_prepared_execution(false);
            // Go `GetPlanFromPlanCache` step 3, before the lookups below.
            // The kept names are the retained statement's, not a binding's.
            let kept = prepared_ast
                .filter(|prepared| std::ptr::eq(prepared.statement(), template))
                .map(crate::PreparedAst::table_names);
            self.session
                .update_prepared_tables_for_plan_cache(template, kept)
                .map_err(MysqlError::from)?;
        }
        // Go `ExecuteStmt`'s `ExecBinaryParam`, under the statement context
        // reset above. Its error is the statement's, reported inside the
        // statement lifecycle that opens below.
        let (params, mut generate_new_plan_error) = match self.session.exec_binary_param(effective, values) {
            Ok(params) => (params, None),
            Err(error) => (
                Vec::new(),
                Some(tidb_executor::compiler::GenerateNewPlanError { error, warnings: Vec::new() }),
            ),
        };
        // A stale read plans afresh, as every other stale read here does
        // (`prepared_plan_cache_environment`).
        let cache_allowed = snapshot_ts_evaluator.is_none()
            && effective.is_some_and(|template| {
                self.session
                    .prepared_plan_cache_allowed_for_statement(template)
            });
        // On a Go plan-cache miss, physical optimization first gives
        // TryFastPlan this shape; the point plan it returns is what later
        // cache hits rebuild. Do not substitute the generic SELECT tree for
        // that point plan merely because both descriptors were retained.
        // Go `generateNewPlan`'s error is the statement's; it too is
        // reported inside that lifecycle.
        // Go `ExecuteStmt` binds the transaction context (`PrepareTxnCtx`)
        // before `Compile` consults the plan cache, so a miss planned there
        // -- an uncorrelated subquery evaluated during optimization included
        // -- reads the statement's snapshot. The candidate is bound inside
        // the statement lifecycle below.
        let candidate = cache_allowed.then(|| statement.plan_cache_stmt()).flatten();
        let is_query = |plan: &&std::sync::Arc<tidb_executor::PlanCacheStmt>| matches!(plan.statement(), Stmt::Query(_));
        let select_candidate = candidate.filter(is_query);
        let fast_select = select_candidate.is_some();
        // A cacheable prepared DML is looked up inside the statement
        // lifecycle below, as a SELECT is: a miss's `Optimize` evaluates an
        // uncorrelated subquery against the statement's snapshot (Go reads
        // it through the provider `ExecuteStmt` started before `Compile`).
        let dml_candidate = candidate.filter(|plan| !is_query(plan));
        let direct_dml = dml_candidate.is_some();
        let direct = fast_select || direct_dml;
        // A retained SELECT a cached plan may serve only needs its values
        // checked as a bind would (the same error, `generateNewPlan`'s); the
        // read shape is the statement's structure, so no bound copy is made.
        // A binding's rewritten statement is bound as before.
        let checked_unbound = fast_select
            && matches!(effective_template, Some(std::borrow::Cow::Borrowed(_)))
            && prepared_ast.is_some();
        if checked_unbound && generate_new_plan_error.is_none() {
            if let Some(prepared) = prepared_ast {
                if let Err(error) = tidb_executor::check_bind(prepared.marker_orders(), &params) {
                    generate_new_plan_error = Some(tidb_executor::compiler::GenerateNewPlanError {
                        error,
                        warnings: Vec::new(),
                    });
                }
            }
        }
        let bound_template = if (direct && !fast_select) || checked_unbound || generate_new_plan_error.is_some() {
            None
        } else {
            // A statement whose values do not bind fails inside the
            // lifecycle that opens below, like a plan `Compile` refuses.
            effective.and_then(|template| {
                tidb_executor::bind_statement(template.clone(), &params)
                    .map_err(|error| {
                        generate_new_plan_error =
                            Some(tidb_executor::compiler::GenerateNewPlanError {
                                error,
                                warnings: Vec::new(),
                            });
                    })
                    .ok()
            })
        };
        let shape = if fast_select {
            // A retained physical SELECT still needs the locking statement's
            // fresh for-update snapshot and lock-value cache on every replay.
            // The shape is structural: the unbound template has the bound
            // statement's.
            match prepared_ast.filter(|_| checked_unbound) {
                Some(prepared) => prepared.lock_clauses().query_shape(self.session.vars().shared_lock_promotion()),
                None => bound_template.as_ref().map_or(StatementReadShape::Unknown, |bound| {
                    self.session.statement_read_shape_bound(bound)
                }),
            }
        } else if direct_dml {
            StatementReadShape::Write
        } else {
            bound_template.as_ref().map_or_else(
                || self.session.statement_read_shape(&sql, &params),
                |bound| self.session.statement_read_shape_bound(bound),
            )
        };
        if effective.is_some_and(|stmt| matches!(stmt, Stmt::Query(_))) {
            let telemetry = self.session.statement_telemetry();
            let result = self.open_statement_result(shape, &resource_group, |session| {
                session.set_binary_prepared_execution(true);
                // Go `Compile` counts the statement once a plan serves it:
                // the retained SELECT's, or one `Optimize` builds. A retained
                // plan that does not bind for these values serves nothing.
                let mut cached_select_served = false;
                let opened = (|| {
                    if let Some(failure) = &generate_new_plan_error {
                        return session.open_failed_generate_new_plan_for(
                            effective.expect("a cached plan retains its statement"),
                            &params,
                            failure.clone(),
                            prepared_ast
                                .expect("a cached plan retains its definition"),
                        );
                    }
                    let cached_select = match &select_candidate {
                        Some(plan) => match session.get_plan_from_plan_cache(
                            plan,
                            &params,
                            effective.expect("cacheable prepared SELECT retains a statement"),
                            binding.as_ref(),
                        ) {
                            Ok(cached) => cached,
                            // Go `generateNewPlan`'s error is the statement's.
                            Err(failure) => {
                                return session.open_failed_generate_new_plan_for(
                                    effective.expect("a cached plan retains its statement"),
                                    &params,
                                    failure,
                                    prepared_ast
                                        .expect("a cached plan retains its definition"),
                                );
                            }
                        },
                        None => None,
                    };
                    if let Some(cached) = &cached_select {
                        cached_select_served = true;
                        session.open_prepared_record_set_for(
                            cached,
                            prepared_ast
                                .expect("cached SELECT retains its definition"),
                        )
                    } else {
                        // A point-plan identity miss rebuilds the ordinary bound plan.
                        let bound = match &bound_template {
                            Some(bound) => bound.clone(),
                            None => tidb_executor::bind_statement(
                                effective
                                    .expect("prepared query retains its template")
                                    .clone(),
                                &params,
                            )?,
                        };
                        if let Some(retained) = retained {
                            session.hand_over_prepared_binding(binding.as_ref(), retained, &params)?;
                        }
                        session.open_bound_record_set_for(
                            bound,
                            prepared_ast
                                .expect("prepared query retains its definition"),
                        )
                    }
                })();
                session.set_binary_prepared_execution(false);
                if let (Some(binding), Ok(_)) = (&binding, &opened) {
                    session.note_prepared_binding(binding);
                }
                if cached_select_served || session.successful_compiles() != compiles {
                    if let Some(count) = stmt_node_count.take() {
                        count.record();
                    }
                }
                if opened.is_err() {
                    session.close_context_of_prepared_stmt();
                }
                opened.map_err(|error| {
                    MysqlError::from(prepared_ast.map_or_else(
                        || error.clone(),
                        |prepared| prepared.schema_change_error(schema_version, error.clone()),
                    ))
                })
            });
            telemetry.update_telemetry_metric();
            let result = result?;
            if let Some(prepared) = prepared_ast {
                prepared.set_schema_version(schema_version);
            }
            telemetry.count_executed_statement();
            return Ok(GeneralExecuteOutcome::Rows(match process_statement {
                Some(statement) => result.with_process_statement(statement),
                None => result,
            }));
        }
        let observed_write = is_write && effective.is_some();
        self.session.set_binary_prepared_execution(true);
        if let Some(stmt) = effective {
            self.session.set_statement_telemetry_info(stmt);
        }
        let attempt = self.with_prelocked_statement(shape, &resource_group, is_write, |session| {
            if let Some(failure) = &generate_new_plan_error {
                let prepared = prepared_ast
                    .or(statement.routed_ast())
                    .expect("a prepared statement retains its definition");
                return session
                    .run_failed_generate_new_plan_for(
                        effective.unwrap_or(prepared.statement()),
                        &params,
                        failure.clone(),
                        prepared,
                    )
                    .map_err(MysqlError::from);
            }
            if let Some(plan) = &dml_candidate {
                let template = effective.expect("cacheable prepared DML retains a statement");
                let prepared = prepared_ast
                    .expect("direct prepared DML has its retained definition");
                match session.get_plan_from_plan_cache(plan, &params, template, binding.as_ref()) {
                    Ok(Some(cached)) => {
                        return session.execute_cached_prepared_dml_for(&cached, prepared).map_err(MysqlError::from);
                    }
                    // Go `generateNewPlan`'s error is the statement's.
                    Err(failure) => {
                        return session
                            .run_failed_generate_new_plan_for(template, &params, failure, prepared)
                            .map_err(MysqlError::from);
                    }
                    // Not cacheable here: the statement compiles as a bound one.
                    Ok(None) => {
                        let bound = tidb_executor::bind_statement(template.clone(), &params)
                            .map_err(|error| MysqlError::from(crate::DriverError::from(error)))?;
                        if let Some(retained) = retained {
                            session.hand_over_prepared_binding(binding.as_ref(), retained, &params).map_err(MysqlError::from)?;
                        }
                        return session.run_parsed_bound_owned_for(bound, prepared).map_err(MysqlError::from);
                    }
                }
            }
            if let Some(bound) = bound_template.as_ref().cloned() {
                if let Some(retained) = retained {
                    session.hand_over_prepared_binding(binding.as_ref(), retained, &params).map_err(MysqlError::from)?;
                }
                session
                    .run_parsed_bound_owned_for(
                        bound,
                        prepared_ast
                            .expect("a retained template has its prepared definition"),
                    )
                    .map_err(MysqlError::from)
            } else {
                let prepared = statement
                    .routed_ast()
                    .expect("a statement without a template is a routed one");
                let bound = tidb_executor::bind_statement(prepared.statement().clone(), &params)
                    .map_err(|error| MysqlError::from(crate::DriverError::from(error)))?;
                session.run_parsed_bound_owned_for(bound, prepared).map_err(MysqlError::from)
            }
        });
        let attempt = attempt.map_err(|error| match prepared_ast {
            Some(prepared) => prepared_schema_change_error(prepared, schema_version, error),
            None => error,
        });
        if attempt.is_ok() {
            if let Some(prepared) = prepared_ast {
                prepared.set_schema_version(schema_version);
            }
        }
        self.session.set_binary_prepared_execution(false);
        self.session.close_context_of_prepared_stmt();
        self.session.update_telemetry_metric();
        if direct || self.session.successful_compiles() != compiles {
            if let Some(count) = stmt_node_count {
                count.record();
            }
        }
        if attempt.is_ok() {
            if let Some(binding) = &binding {
                self.session.note_prepared_binding(binding);
            }
            self.session.count_executed_statement();
        }
        if observed_write {
            let affected_rows = match &attempt {
                Ok(StmtOutput::Affected(count)) => *count,
                _ => 0,
            };
            self.session.finish_routed_statement_observation_with_error(
                attempt.is_ok(),
                affected_rows,
                attempt.as_ref().err().map(Into::into),
            );
        }
        let output = attempt?;
        let affected_rows = match &output {
            StmtOutput::Affected(count) => *count,
            StmtOutput::Rows { .. } | StmtOutput::Done(_) => 0,
        };
        if is_write {
            self.session.add_statement_read_keys(affected_rows);
        }
        if let StmtOutput::Rows { columns, rows } = output {
            let result = self.materialized_result(&columns, rows);
            return Ok(GeneralExecuteOutcome::Rows(match process_statement {
                Some(statement) => result.with_process_statement(statement),
                None => result,
            }));
        }
        let outcome = WriteOutcome {
            affected_rows,
            last_insert_id: self.session.statement_insert_id(),
        };
        self.node.ok_packet = outcome;
        Ok(GeneralExecuteOutcome::Write(outcome))
    }

    /// Whether a prepared statement may run where only reads may: Go
    /// `validateStatementReadOnlyInStaleness` for a stale read, then
    /// `planner.Optimize` -> `allowInReadOnlyMode` (plan-cache hits included).
    #[cold]
    #[inline(never)]
    fn check_prepared_read_only(&self, statement: &PreparedGeneral) -> Result<(), MysqlError> {
        let parsed;
        let prepared = match statement.template().or_else(|| statement.transaction_control()) {
            Some(retained) => Some(retained),
            None => {
                parsed = (*self.session).parse_statement(statement.sql()).ok();
                parsed.as_ref()
            }
        };
        self.session
            .validate_execute_read_only_in_staleness(prepared)
            .map_err(MysqlError::from)?;
        match prepared {
            Some(prepared) => self
                .session
                .validate_statement_read_only_mode(prepared)
                .map_err(MysqlError::from),
            None => Ok(()),
        }
    }

    /// The result set of a statement that answered its rows whole.
    #[cold]
    #[inline(never)]
    fn materialized_result(
        &self,
        columns: &[(String, tidb_datatype::FieldType)],
        rows: Vec<Vec<tidb_datatype::Datum>>,
    ) -> QueryResult<'s> {
        let source = MaterializedResultSetSource::new(
            crate::domain::pipeline_session::select_fields(columns),
            rows,
        );
        QueryResult::new(Box::new(source))
            .with_cursor_materialization(
                columns.iter().map(|(_, field)| field.clone()).collect::<std::sync::Arc<[_]>>(),
                self.session.result_materialization_authority(),
            )
            .with_statement_output(&crate::domain::resultset_source::StatementStatus::of(&self.session))
    }
}

/// `error` as an EXECUTE reports it: what `prepared` maps it to when the
/// schema has moved on since its PREPARE.
#[cold]
#[inline(never)]
fn prepared_schema_change_error(prepared: &crate::PreparedAst, schema_version: u64, error: MysqlError) -> MysqlError {
    let driver_error = tidb_driver_error::DriverError::from(error.clone());
    let mapped = prepared.schema_change_error(schema_version, driver_error);
    if mapped.clone().to_mysql_error().code != error.code {
        return MysqlError::from(mapped);
    }
    error
}

/// The steps Go's `ExecuteStmt` takes for each statement kind, run by
/// [`ClusterServerSession::execute_stmt`] and by internal callers that know the
/// statement's kind.
impl<'s> ClusterServerSession<'s> {
    pub(crate) fn local_infile_path_parsed(
        &mut self,
        _sql: &str,
        stmt: &Stmt,
    ) -> Result<Option<String>, MysqlError> {
        // Go `LoadDataExec.Open` asks the client for a LOCAL load's file.
        if let Stmt::Dml(dml) = stmt {
            if let tidb_ast::DmlStmt::LoadData(load) = dml.as_ref() {
                return Ok(load.local.then(|| load.path.clone()));
            }
        }
        // Go `clientConn.handlePlanReplayerDump`'s and
        // `handlePlanReplayerLoad`'s `getDataFromPath`; an empty LOAD path
        // fails in the executor.
        if let Some(path) = plan_replayer_dump_file(stmt) {
            return Ok(Some(path.to_owned()));
        }
        if let Some(path) = plan_replayer_load_file(stmt).filter(|path| !path.is_empty()) {
            return Ok(Some(path.to_owned()));
        }
        let Some(statement) = prepare_cluster_load_stats_parsed(stmt) else {
            return Ok(None);
        };
        if statement.path.is_empty() {
            return Err(MysqlError::unknown("Load Stats: file path is empty"));
        }
        Ok(Some(statement.path))
    }

    pub(crate) fn accept_local_infile_parsed(
        &mut self,
        _sql: &str,
        stmt: &Stmt,
    ) -> Result<(), MysqlError> {
        // The executor is built against the current schema, as the write
        // door builds every statement.
        self.rebuild_catalog_if_stale();
        if let Stmt::Admin(admin) = stmt {
            if let tidb_ast::AdminStmt::PlanReplayer(replayer) = admin.as_ref() {
                // Go `PlanReplayerExec.Next` up to `prepare`.
                return tidb_executor::plan_replayer::PlanReplayerExec::plan_replayer_stmt(&mut *self.session, replayer).map(drop).map_err(MysqlError::from);
            }
        }
        self.session.preprocess_load_data_local(stmt).map_err(MysqlError::from)
    }

    pub(crate) fn execute_local_infile_parsed(
        &mut self,
        sql: &str,
        stmt: &Stmt,
        path: &str,
        file: &std::sync::Arc<dyn tidb_executor::load_data::LoadDataReaderBuilder>,
    ) -> Result<WriteOutcome, MysqlError> {
        self.session.clear_statement_message();
        if matches!(stmt, Stmt::Dml(dml) if matches!(dml.as_ref(), tidb_ast::DmlStmt::LoadData(_)))
        {
            // The load is an ordinary write over the client's file.
            self.session.set_load_data_reader_builder(std::sync::Arc::downgrade(file));
            let outcome = self.observe_routed_statement(sql, stmt, true, |node| {
                node.execute_ordinary_write_parsed(sql, stmt)
            });
            self.session.clear_local_infile();
            return outcome;
        }
        self.observe_routed_statement(sql, stmt, true, |node| node.handle_file_trans_in_conn(stmt, path, file))
    }

    /// Go `handleFileTransInConn`'s handlers of the statements that parse
    /// the client's file whole.
    fn handle_file_trans_in_conn(
        &mut self,
        stmt: &Stmt,
        path: &str,
        file: &std::sync::Arc<dyn tidb_executor::load_data::LoadDataReaderBuilder>,
    ) -> Result<WriteOutcome, MysqlError> {
        // Go `getDataFromPath`.
        let data = &tidb_executor::load_data::get_data_from_path(&**file, path)
            .map_err(|error| MysqlError::unknown(error.to_string()))?[..];
        if plan_replayer_dump_file(stmt).is_some() {
            tidb_executor::plan_replayer::PlanReplayerExec::handle_plan_replayer_dump(&mut *self.session, data).map_err(MysqlError::from)?;
            return Ok(WriteOutcome::default());
        }
        if plan_replayer_load_file(stmt).is_some() {
            // Go `handlePlanReplayerLoad`.
            tidb_executor::plan_replayer::PlanReplayerExec::take_plan_replayer_load_info(&mut *self.session).map_err(MysqlError::from)?;
            if !data.is_empty() {
                tidb_executor::plan_replayer::PlanReplayerLoad::plan_replayer_load_update(self, data)?;
            }
            return Ok(WriteOutcome::default());
        }
        if prepare_cluster_load_stats_parsed(stmt).is_none() {
            return Err(MysqlError::unknown(
                "statement did not request a client-local file",
            ));
        }
        self.run_load_stats(data)
    }

    /// Maps `BEGIN`/`COMMIT`/`ROLLBACK` onto the connection's buffer.
    ///
    /// The driver session owns the *state* (so `in_transaction` and the
    /// statement's OK-packet status flag agree with the in-process tier); this
    /// adds what the state means for cluster storage.
    pub(crate) fn control_transaction(&mut self, sql: &str) -> Result<Option<bool>, MysqlError> {
        let stmt = (*self.session).parse_statement(sql).map_err(MysqlError::from)?;
        self.control_transaction_parsed(sql, &stmt)
    }

    pub(crate) fn control_transaction_parsed(
        &mut self,
        sql: &str,
        stmt: &Stmt,
    ) -> Result<Option<bool>, MysqlError> {
        // Go `executeStmtImpl`'s `loadCommonGlobalVariablesIfNeeded`.
        self.session
            .load_common_global_variables_if_needed()
            .map_err(MysqlError::from)?;
        // An EXECUTE of a prepared BEGIN, COMMIT or ROLLBACK is that statement.
        let executed = self
            .executed_transaction_control(stmt)
            .map_err(|error| self.record_statement_failure(error))?;
        let (sql, stmt) = executed.as_ref().map_or((sql, stmt), |(sql, stmt)| (sql.as_str(), stmt));
        let observed = classify_transaction_control_stmt(stmt).is_some();
        // Go runs a transaction statement as any other: `session.ExecuteStmt`
        // compiles its `Simple` plan and `runStmt` drives the `SimpleExec`.
        let _execute_stmt =
            observed.then(|| tidb_tracing::begin_thread_region_scope("session.ExecuteStmt"));
        if observed {
            let compile_started = tidb_goruntime::time::Instant::now();
            compile_simple_statement(sql);
            self.session.observe_compile_duration(compile_started.elapsed());
            self.session.begin_routed_statement_observation(sql, stmt);
            self.session.clear_statement_message();
        }
        let result = self
            .control_transaction_parsed_inner(sql, stmt)
            .map_err(|error| self.record_statement_failure(error));
        if observed {
            self.session.finish_routed_statement_observation_with_error(
                result.is_ok(),
                0,
                result.as_ref().err().map(Into::into),
            );
        }
        result
    }

    #[cfg(test)]
    pub(crate) fn execute_write(
        &mut self,
        sql: &str,
    ) -> Result<Option<WriteOutcome>, MysqlError> {
        let stmt = (*self.session).parse_statement(sql).map_err(|error| {
            self.session.record_parse_failure(&error);
            MysqlError::from(error)
        })?;
        self.execute_write_parsed(sql, &stmt)
    }

    /// One parse per command (Go `session.ParseSQL`, done by the connection
    /// through [`Session::parse_at_statement_boundary`]); routing, the SET door, the
    /// kind, the resource group, the prelock keys and the run all read that
    /// node.
    /// Go `ExecuteInternal`: one statement of internal SQL through
    /// [`ClusterServerSession::execute_stmt`]. Answers the rows of a result set, none
    /// otherwise; [`Session::affected_rows`] then holds the count.
    pub fn execute_internal(
        &mut self,
        sql: &str,
    ) -> Result<Vec<Vec<tidb_datatype::Datum>>, MysqlError> {
        Ok(self.execute_internal_fields(sql)?.0)
    }

    /// [`Self::execute_internal`] answering the result fields beside the
    /// rows, as Go `ExecRestrictedSQL` does.
    pub(crate) fn execute_internal_fields(
        &mut self,
        sql: &str,
    ) -> Result<
        (
            Vec<Vec<tidb_datatype::Datum>>,
            Vec<tidb_executor::adapter::ResultFieldMetadata>,
        ),
        MysqlError,
    > {
        self.execute_internal_fields_under(None, sql, |fields, _| fields)
    }

    /// Go `ExecuteInternal(ctx, sql)`; `context` holds `ctx`'s trace values
    /// and `fields_of` is [`Self::execute_internal_stmt`]'s.
    fn execute_internal_fields_under<F: Default>(
        &mut self,
        context: Option<&tikv_client::trace::TraceContext>,
        sql: &str,
        fields_of: impl FnOnce(Vec<tidb_executor::adapter::ResultFieldMetadata>, &[tidb_datatype::FieldType]) -> F,
    ) -> Result<(Vec<Vec<tidb_datatype::Datum>>, F), MysqlError> {
        crate::session_traceevent::with_internal_trace(context, sql, || {
            let stmt = self
                .session
                .parse_at_statement_boundary(sql)
                .map_err(MysqlError::from)?;
            self.execute_internal_stmt(sql, &stmt, fields_of)
        })
    }

    /// [`Self::execute_internal_fields`] of a statement whose boundary is
    /// already open (Go `ExecuteInternalStmt`). `fields_of` builds the
    /// answered fields from the wire metadata and the columns' own types;
    /// a statement without a result set has none.
    pub(super) fn execute_internal_stmt<F: Default>(
        &mut self,
        sql: &str,
        stmt: &Stmt,
        fields_of: impl FnOnce(Vec<tidb_executor::adapter::ResultFieldMetadata>, &[tidb_datatype::FieldType]) -> F,
    ) -> Result<(Vec<Vec<tidb_datatype::Datum>>, F), MysqlError> {
        // Go `ExecuteInternalStmt` defers SetGoroutineLabels(ctx), including
        // errors and panics. Internal system-table SQL must not replace the
        // enclosing DDL job's profiling identity after it returns.
        struct RestoreLabels(Option<tidb_cpuprofile::labels::LabelSet>);
        impl Drop for RestoreLabels {
            fn drop(&mut self) {
                tidb_cpuprofile::labels::set_goroutine_labels(self.0.take());
            }
        }
        let _labels = RestoreLabels(tidb_cpuprofile::labels::goroutine_labels());
        let Some(mut result) = self.reborrow().execute_stmt(sql, stmt)? else {
            return Ok((Vec::new(), F::default()));
        };
        let to_sql_error = |error: tidb_terror::MysqlError| error;
        let source = result.source();
        let fields = fields_of(source.fields().map_err(to_sql_error)?, source.field_types());
        let mut rows = Vec::new();
        loop {
            let batch = source.next_batch(1024).map_err(to_sql_error)?;
            if batch.is_empty() {
                break;
            }
            rows.extend(batch);
        }
        source.finish().map_err(to_sql_error)?;
        source.close().map_err(to_sql_error)?;
        Ok((rows, fields))
    }

    /// [`Self::run_statement`] for a caller that runs a statement for its
    /// OK outcome, opening a query itself when there is none.
    pub(crate) fn execute_write_parsed(
        &mut self,
        sql: &str,
        stmt: &Stmt,
    ) -> Result<Option<WriteOutcome>, MysqlError> {
        Ok(match self.run_statement(sql, stmt, false)? {
            Executed::Done(outcome) => Some(outcome),
            Executed::Query(_) | Executed::Trace => None,
        })
    }

    /// Go `PrepareTxnCtx` and `ResetContextOfStmt`: once per statement,
    /// before it is compiled.
    fn begin_statement(&mut self) {
        // Go builds a fresh `TxnCtx` -- membuffer and GLOBAL temporary rows --
        // for every statement no transaction continues into: neither this
        // node's explicit transaction nor one the session itself opened.
        if self.node.txn.explicit().is_none() {
            self.session.start_statement_transaction_scope();
        }
        self.session.count_txn_statement(self.node.txn.explicit().is_none());
        self.session.clear_statement_message();
        // No plan the previous statement compiled outlives it.
        self.session.clear_precompiled_statement();
        // A statement without a query result leaves no result field names.
        self.session.last_result_output_names = tidb_datatype::OutputNames::default();
        // Go resolves and plans against the current infoschema before it
        // chooses a statement snapshot. Keep schema refresh ahead of routing,
        // access-shape classification, and the statement lifecycle.
        self.rebuild_catalog_if_stale();
    }

    /// Go `executor.Compiler.Compile` as this node runs it: the plan kind
    /// that decides which executor runs the statement, as Go's
    /// `executorBuilder.build` switches on the plan's type. Preceded by
    /// `ExecuteStmt`'s `validateStatementReadOnlyInStaleness`
    /// (`session.go:2485`), and starts with `checkSEMStmt`, as Go's
    /// `PlanBuilder.Build` does for every statement.
    fn compile(&mut self, sql: &str, stmt: &Stmt) -> Result<CompiledStatement, MysqlError> {
        // Go `validateStatementInTxn` asks `vars.InTxn()`: a BEGIN, or an
        // autocommit-off transaction once it activated -- not one a
        // statement that read nothing left pending.
        let in_txn = self.session.server_status_in_trans();
        self
            .session
            .validate_statement_in_txn(stmt, in_txn)
            .map_err(MysqlError::from)?;
        self
            .session
            .validate_statement_read_only_in_staleness(stmt)
            .map_err(MysqlError::from)?;
        self.compile_validated(sql, stmt)
            .inspect_err(|error| self.session.log_compile_failure(sql, &error.into()))
    }

    /// Go `Compiler.Compile` and the executor its plan builds.
    fn compile_validated(&mut self, sql: &str, stmt: &Stmt) -> Result<CompiledStatement, MysqlError> {
        self
            .session
            .validate_statement_read_only_mode(stmt)
            .map_err(MysqlError::from)?;
        self
            .session
            .check_sem_stmt(sql, stmt)
            .map_err(MysqlError::from)?;
        self.session.restore_statement_variables();
        // Go `buildDDL` builds a CREATE VIEW body, whose non-correlated
        // subqueries `Build` evaluates (`EvalSubqueryFirstRow`), so that one
        // DDL compiles with a statement snapshot to read through.
        let executor = if matches!(stmt, Stmt::Ddl(ddl) if matches!(**ddl, tidb_ast::DdlStmt::CreateView(_)))
        {
            let resource_group = self.session.current_resource_group().to_owned();
            self.probe_statement(StatementReadShape::Unknown, &resource_group, |session| {
                session.compile_statement(stmt).map_err(MysqlError::from)
            })?
        } else {
            self
                .session
                .compile_statement(stmt)
                .map_err(MysqlError::from)?
        };
        // An account statement's `SimpleExec` commits the user's transaction
        // after `Compile` ([`Self::run_account_executor`]).
        if matches!(executor, CompiledExecutor::Simple(_)) && Session::is_account_statement(stmt) {
            return Ok(CompiledStatement::AccountSimple);
        }
        // The node's own executors answer whatever shape the plan has.
        let route = self.route_for(stmt, &executor)?;
        if !matches!(route, StatementRoute::Ordinary) {
            // Go's preprocessor writes `StmtCtx` as it walks (the noop
            // warnings, `IgnoreCalcFoundRows`); a stored-state statement
            // leaves the funnel whose compile phase would take that walk.
            if let Some((_, mut scan)) = self.session.take_precompiled_preprocess(stmt) {
                self.session.record_preprocess_effects(&mut scan);
            }
            return Ok(CompiledStatement::StoredState(route));
        }
        // The session's FLUSH commits it the same way (`SimpleExec.autoNewTxn`).
        if matches!(executor, CompiledExecutor::Simple(_))
            && Session::simple_exec_new_txn_in_stmt(stmt)
        {
            return Ok(CompiledStatement::AccountSimple);
        }
        if matches!(stmt, Stmt::Session(node) if matches!(node.as_ref(), tidb_ast::SessionStmt::Set(_) | tidb_ast::SessionStmt::SetPassword(_)))
        {
            return Ok(CompiledStatement::Set);
        }
        if self.session.statement_kind_parsed(stmt) == StmtKind::Write {
            return Ok(if matches!(executor, CompiledExecutor::Simple(_)) {
                CompiledStatement::Simple
            } else {
                CompiledStatement::Write
            });
        }
        if matches!(stmt, Stmt::Admin(admin) if matches!(admin.as_ref(), tidb_ast::AdminStmt::Trace(_)))
        {
            return Ok(CompiledStatement::Trace);
        }
        Ok(CompiledStatement::Query)
    }

    /// Go's `runStmt` for a compiled statement that answers no result set.
    fn run_without_result(
        &mut self,
        compiled: CompiledStatement,
        sql: &str,
        stmt: &Stmt,
    ) -> Result<WriteOutcome, MysqlError> {
        match compiled {
            CompiledStatement::StoredState(route) => self.auto_commit_after_stmt(|node| {
                Ok(node
                    .run_routed_statement(route, sql, stmt)?
                    .expect("a stored-state route answers an outcome"))
            }),
            // Go runs `SetExecutor` through the ordinary statement
            // lifecycle: a value's subquery reads the statement snapshot,
            // and a failure is recorded as the statement's error.
            CompiledStatement::AccountSimple => self.auto_commit_after_stmt(|node| {
                node.observe_routed_write(sql, stmt, |node| node.run_account_executor(sql, stmt))
            }),
            CompiledStatement::Set => self.observe_routed_write(sql, stmt, |node| {
                let outcome = node.execute_ordinary_write_parsed(sql, stmt)?;
                // SET autocommit=1 may commit the open transaction.
                node.commit_if_session_left_transaction()?;
                Ok(outcome)
            }),
            // Go `session.ExecuteStmt`: compile and `runStmt`, the autocommit
            // commit included.
            CompiledStatement::Write | CompiledStatement::Simple => self.observe_routed_write(sql, stmt, |node| {
                node.execute_ordinary_write_parsed(sql, stmt)
            }),
            CompiledStatement::Trace | CompiledStatement::Query => {
                unreachable!("a result-set plan is opened, not run for an outcome")
            }
        }
    }

    pub(crate) fn execute(self, sql: &str) -> Result<QueryResult<'s>, MysqlError> {
        let stmt = (*self.session).parse_statement(sql).map_err(|error| {
            self.session.record_parse_failure(&error);
            MysqlError::from(error)
        })?;
        self.execute_parsed(sql, &stmt)
    }

    /// One parse per command (Go `session.ParseSQL`, done by the connection
    /// through [`Session::parse_at_statement_boundary`]).
    pub(crate) fn execute_parsed(
        mut self,
        sql: &str,
        stmt: &Stmt,
    ) -> Result<QueryResult<'s>, MysqlError> {
        match self.run_statement(sql, stmt, false)? {
            Executed::Done(outcome) => Ok(QueryResult::new(Box::new(
                crate::domain::pipeline_session::affected_rows_source(outcome.affected_rows),
            ))),
            Executed::Query(_execute_stmt) => self.open_query(sql, stmt),
            Executed::Trace => self.execute_trace(sql, stmt),
        }
    }

    /// Go's `runStmt` for a statement that answers a result set.
    fn open_query(mut self, sql: &str, stmt: &Stmt) -> Result<QueryResult<'s>, MysqlError> {
        if let Stmt::Dml(dml) = stmt {
            if let tidb_ast::DmlStmt::Batch(batch) = dml.as_ref() {
                return self.run_non_transactional_dml(batch);
            }
        }
        // Go `handleStmt`'s `ContextWithInitializedExecDetails`, before the
        // statement below can reach storage -- and before `ExecuteStmt`
        // publishes the process info, which takes the digest computed here.
        self.session.context_with_initialized_exec_details(sql);
        let process_statement = match self.session.pending_statement_digest(sql) {
            Some(digest) => self
                .session
                .retain_process_statement_with_digest(sql, &digest),
            None => self.session.retain_process_statement(sql),
        };
        let resource_group = self.session.statement_resource_group(stmt).into_owned();
        let shape = self.session.statement_read_shape_bound(stmt);
        self.session.on_stmt_start(stmt);
        self.lifecycle().on_provider_stmt_start(stmt)?;
        // Go `ExecuteStmt`'s deferred `OnStmtEnd`: a query's ExecuteStmt
        // returns its record set before the rows are read.
        self.node.txn.events_mut().on_stmt_end();
        let telemetry = self.session.statement_telemetry();
        // Go `ExecuteStmt` compiles a locking SELECT once; its
        // `handlePessimisticLockError` re-opens the compiled plan.
        self.session.forget_exec_stmt();
        let result = self.open_statement_result(shape, &resource_group, |session| {
            match session.take_retry_exec_stmt().map(|kept| *kept) {
                Some(crate::dispatch::ExecStmt::Query(compiled)) => {
                    session.open_compiled_query_retry(Box::new(compiled), sql)
                }
                _ => session.open_record_set_parsed(stmt.clone(), sql),
            }
            .map_err(MysqlError::from)
        });
        // Go `runStmt`'s `updateTelemetryMetric` after `Exec` opened the
        // record set (once, whatever retries it took), and `ExecuteStmt`'s
        // count when it succeeded.
        telemetry.update_telemetry_metric();
        let result = result?;
        telemetry.count_executed_statement();
        Ok(match process_statement {
            Some(statement) => result.with_process_statement(statement),
            None => result,
        })
    }
}


/// The cluster's [`ClusterDdl`] as the session's [`tidb_executor::ddl_exec::DdlService`]:
/// the same publish-and-refresh call, with its client error carried across the
/// crate boundary as the already-classified `(code, state, message)` triple.
/// The cluster account writer and this node's system sessions as the
/// session's [`AccountService`].
///
/// [`AccountService`]: crate::stored_state_service::AccountService
struct ClusterAccountService {
    accounts: Arc<dyn ClusterAccountWriter>,
    /// The node, whose domain pool Go's executor takes its system session
    /// from (`GetSysSession`).
    factory: Weak<Domain>,
}

impl crate::stored_state_service::AccountService for ClusterAccountService {
    fn load_accounts(&self) -> Result<PrivilegeRegistry, tidb_driver_error::DriverError> {
        self.accounts
            .load_accounts()
            .map_err(tidb_driver_error::DriverError::unsupported)
    }

    fn system_session(
        &self,
    ) -> Result<Box<dyn crate::user_table::AccountSqlSession>, tidb_driver_error::DriverError> {
        let factory = self.factory.upgrade().ok_or_else(|| {
            tidb_driver_error::DriverError::unsupported("cluster session factory is stopped")
        })?;
        let mut session = factory
            .open_system_session()
            .map_err(tidb_driver_error::DriverError::from)?;
        // Go's privilege SQL runs under `kv.InternalTxnPrivilege`.
        session.set_internal_request_source(tidb_kv::INTERNAL_TXN_PRIVILEGE);
        Ok(Box::new(AccountSystemSession(session)))
    }

    fn notify_update_privilege(&self, users: &[String]) -> Result<(), tidb_driver_error::DriverError> {
        self.accounts
            .notify_update_privilege(users)
            .map_err(tidb_driver_error::DriverError::unsupported)
    }
}

/// A system session running an account executor's SQL.
struct AccountSystemSession(Session);

/// Go `withRestrictedSQLExecutor` without `ExecOptionUseCurSession`: each
/// statement takes an internal session of this node (`getInternalSession`)
/// and runs in that session's own autocommit transaction.
pub(crate) struct NodeRestrictedSql {
    factory: Weak<Domain>,
    /// Go's `s`, the session the executor was taken from.
    issuer: Arc<crate::restricted_sql::RestrictedSqlIssuer>,
}

impl NodeRestrictedSql {
    /// The domain's own executor, which no session issues.
    pub(crate) fn new(factory: Weak<Domain>) -> Self {
        Self::of_issuer(factory, Arc::default())
    }

    pub(crate) fn of_issuer(
        factory: Weak<Domain>,
        issuer: Arc<crate::restricted_sql::RestrictedSqlIssuer>,
    ) -> Self {
        Self { factory, issuer }
    }
}

impl NodeRestrictedSql {
    /// One statement on a fresh internal session of this node (Go
    /// `getInternalSession`), under the caller's `ExecOption`.
    fn run(
        &self,
        context: &dyn tidb_sqlexec::ExecutionContext,
        option: &tidb_sqlexec::ExecOption,
        sql: &str,
    ) -> Result<
        (
            Vec<Vec<tidb_datatype::Datum>>,
            Vec<tidb_resolve::ResultFieldRef>,
        ),
        tidb_sqlexec::SqlExecError,
    > {
        let factory = self.factory.upgrade().ok_or_else(|| {
            tidb_domain_core::sys_session::stats_session_error("cluster session factory is stopped")
        })?;
        let mut session = factory.open_system_session().map_err(tidb_sqlexec::SqlExecError::from)?;
        // Go's internal session is a `sysSessionPool` session that
        // `rebuildSysVarCache` ran every GLOBAL `SetGlobal` hook on, so it
        // carries the value `tidb_redact_log`'s hook last stored
        // (`s.EnableRedactLog = val; errors.RedactLogEnabled.Store(val)`).
        // Reading the GLOBAL tier here instead can load it through restricted
        // SQL, which re-enters this function.
        session.vars.set_enable_redact_log(
            match tidb_mysql::errors::redaction_mode() {
                tidb_mysql::errors::RedactionMode::Enabled => tidb_vardef::tidb_vars::ON,
                tidb_mysql::errors::RedactionMode::Marker => tidb_vardef::tidb_vars::MARKER,
                tidb_mysql::errors::RedactionMode::Disabled => tidb_vardef::tidb_vars::OFF,
            }
            .to_owned(),
        );
        self.issuer
            .inherit(&mut session)
            .map_err(|error| -> tidb_sqlexec::SqlExecError { error.to_mysql_error().message.into() })?;
        let result = with_exec_option(&mut session, option, |session| {
            execute_internal_under(session, context, sql)
        });
        if !option.ignore_warning {
            self.issuer.append_warnings(&session.warnings);
        }
        result
    }
}

impl tidb_sqlexec::RestrictedSqlExecutor for NodeRestrictedSql {
    fn parse_with_params(
        &self,
        _context: &dyn tidb_sqlexec::ExecutionContext,
        sql: &str,
        arguments: &[tidb_sqlescape::SqlArg<'_>],
    ) -> Result<tidb_ast::Stmt, tidb_sqlexec::SqlExecError> {
        tidb_parser::parse(&sql_with_params(sql, arguments)?).map_err(|error| {
            tidb_domain_core::sys_session::stats_session_error(format!("{error:?}"))
        })
    }

    fn exec_restricted_stmt(
        &self,
        context: &dyn tidb_sqlexec::ExecutionContext,
        statement: &tidb_ast::Stmt,
        options: &[tidb_sqlexec::OptionFuncAlias],
    ) -> Result<
        (
            Vec<Vec<tidb_datatype::Datum>>,
            Vec<tidb_resolve::ResultFieldRef>,
        ),
        tidb_sqlexec::SqlExecError,
    > {
        let sql = String::from_utf8(statement.original_text().to_vec())?;
        self.run(context, &tidb_sqlexec::exec_option(options), &sql)
    }

    fn exec_restricted_sql(
        &self,
        context: &dyn tidb_sqlexec::ExecutionContext,
        options: &[tidb_sqlexec::OptionFuncAlias],
        sql: &str,
        arguments: &[tidb_sqlescape::SqlArg<'_>],
    ) -> Result<
        (
            Vec<Vec<tidb_datatype::Datum>>,
            Vec<tidb_resolve::ResultFieldRef>,
        ),
        tidb_sqlexec::SqlExecError,
    > {
        self.run(context, &tidb_sqlexec::exec_option(options), &sql_with_params(sql, arguments)?)
    }
}

/// A system session of the domain (Go `BaseExecutor.GetSysSession`) as its
/// `GetSQLExecutor()`.
pub struct SystemSqlExecutor(tidb_goruntime::sync::Mutex<Session>);

impl SystemSqlExecutor {
    /// `session` as its `GetSQLExecutor()`.
    #[must_use]
    pub fn new(session: Session) -> Self {
        Self(tidb_goruntime::sync::Mutex::new(session))
    }

    fn record_set(
        &self,
        context: &dyn tidb_sqlexec::ExecutionContext,
        sql: &str,
    ) -> Result<Option<Box<dyn tidb_sqlexec::RecordSet>>, tidb_sqlexec::SqlExecError> {
        let mut session = self.0.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let (rows, fields) = execute_internal_under(&mut session, context, sql)?;
        Ok((!fields.is_empty()).then(|| {
            Box::new(tidb_sqlexec::SimpleRecordSet::new(fields, rows, 1024))
                as Box<dyn tidb_sqlexec::RecordSet>
        }))
    }
}

impl SystemSqlExecutor {
    /// The session itself, for its non-statement API (transactions).
    pub(crate) fn with_session<T>(&self, run: impl FnOnce(&mut Session) -> T) -> T {
        run(&mut self.0.lock().unwrap_or_else(std::sync::PoisonError::into_inner))
    }

    /// Go `GetSessionVars().StmtCtx.AffectedRows()` of the session's last
    /// statement.
    pub(crate) fn affected_rows(&self) -> u64 {
        self.0.lock().unwrap_or_else(std::sync::PoisonError::into_inner).affected_rows()
    }

    /// Go `withRestrictedSQLExecutor`: the statement on this session under
    /// `ExecOptionUseCurSession`, on a fresh internal session of its node
    /// otherwise.
    fn restricted(
        &self,
        context: &dyn tidb_sqlexec::ExecutionContext,
        options: &[tidb_sqlexec::OptionFuncAlias],
        sql: &str,
    ) -> Result<
        (
            Vec<Vec<tidb_datatype::Datum>>,
            Vec<tidb_resolve::ResultFieldRef>,
        ),
        tidb_sqlexec::SqlExecError,
    > {
        self.0.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
            .execute_restricted_sql(context, options, sql, &[])
    }
}

impl tidb_executor::fast_check_table::SysSession for SystemSqlExecutor {
    fn set_session_var(&self, name: &str, value: String) -> Result<(), crate::DriverError> {
        self.with_session(|session| session.set_session_sys_var(name, value))
    }

    fn bind_snapshot(&self, read_ts: u64, is: tidb_infoschema::SessionExtendedInfoSchema) {
        self.with_session(|session| session.bind_snapshot(read_ts, is));
    }

    fn stmt_context(&self) -> tidb_sessionctx::StmtContext {
        self.with_session(|session| session.statement_context(false))
    }
}

impl tidb_ddl_build::session_pool::DdlSysSession for SystemSqlExecutor {
    fn get_restricted_sql_executor(&self) -> &dyn tidb_sqlexec::RestrictedSqlExecutor {
        self
    }

    fn time_zone(&self) -> String {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .vars
            .get_system("time_zone")
            .unwrap_or_default()
    }

    fn set_time_zone(&self, name: &str) -> Result<(), tidb_terror::MysqlError> {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .set_session_sys_var("time_zone", name.to_owned())
            .map_err(|error| error.to_mysql_error())
    }

    fn set_analyze_dist_sql_scan_concurrency(&self, n: i64) -> Result<(), tidb_terror::MysqlError> {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .set_session_sys_var(tidb_vardef::tidb_vars::TIDB_ANALYZE_DIST_SQL_SCAN_CONCURRENCY, n.to_string())
            .map_err(|error| error.to_mysql_error())
    }
}

impl tidb_sqlexec::RestrictedSqlExecutor for SystemSqlExecutor {
    fn parse_with_params(
        &self,
        _context: &dyn tidb_sqlexec::ExecutionContext,
        sql: &str,
        arguments: &[tidb_sqlescape::SqlArg<'_>],
    ) -> Result<tidb_ast::Stmt, tidb_sqlexec::SqlExecError> {
        tidb_parser::parse(&sql_with_params(sql, arguments)?).map_err(|error| {
            tidb_domain_core::sys_session::stats_session_error(format!("{error:?}"))
        })
    }

    fn exec_restricted_stmt(
        &self,
        context: &dyn tidb_sqlexec::ExecutionContext,
        statement: &tidb_ast::Stmt,
        options: &[tidb_sqlexec::OptionFuncAlias],
    ) -> Result<
        (
            Vec<Vec<tidb_datatype::Datum>>,
            Vec<tidb_resolve::ResultFieldRef>,
        ),
        tidb_sqlexec::SqlExecError,
    > {
        let sql = String::from_utf8(statement.original_text().to_vec())?;
        self.restricted(context, options, &sql)
    }

    fn exec_restricted_sql(
        &self,
        context: &dyn tidb_sqlexec::ExecutionContext,
        options: &[tidb_sqlexec::OptionFuncAlias],
        sql: &str,
        arguments: &[tidb_sqlescape::SqlArg<'_>],
    ) -> Result<
        (
            Vec<Vec<tidb_datatype::Datum>>,
            Vec<tidb_resolve::ResultFieldRef>,
        ),
        tidb_sqlexec::SqlExecError,
    > {
        self.restricted(context, options, &sql_with_params(sql, arguments)?)
    }
}

impl tidb_sqlexec::SqlExecutor for SystemSqlExecutor {
    fn execute(
        &self,
        context: &dyn tidb_sqlexec::ExecutionContext,
        sql: &str,
    ) -> Result<Vec<Box<dyn tidb_sqlexec::RecordSet>>, tidb_sqlexec::SqlExecError> {
        Ok(self.record_set(context, sql)?.into_iter().collect())
    }

    fn execute_internal(
        &self,
        context: &dyn tidb_sqlexec::ExecutionContext,
        sql: &str,
        arguments: &[tidb_sqlescape::SqlArg<'_>],
    ) -> Result<Option<Box<dyn tidb_sqlexec::RecordSet>>, tidb_sqlexec::SqlExecError> {
        self.record_set(context, &sql_with_params(sql, arguments)?)
    }

    fn execute_stmt(
        &self,
        context: &dyn tidb_sqlexec::ExecutionContext,
        statement: &tidb_ast::Stmt,
    ) -> Result<Option<Box<dyn tidb_sqlexec::RecordSet>>, tidb_sqlexec::SqlExecError> {
        let sql = String::from_utf8(statement.original_text().to_vec())?;
        self.record_set(context, &sql)
    }
}

/// Go `useCurrentSession` / `getInternalSession`'s `ExecOption` on the
/// session a restricted statement runs on -- the snapshot, statistics
/// version, analyze snapshot, DDL analyze and partition prune mode -- and
/// their `clean`, which restores them afterwards.
pub(crate) fn with_exec_option<T>(
    session: &mut Session,
    option: &tidb_sqlexec::ExecOption,
    run: impl FnOnce(&mut Session) -> Result<T, tidb_sqlexec::SqlExecError>,
) -> Result<T, tidb_sqlexec::SqlExecError> {
    with_exec_option_of(session, |session| session, option, run)
}

/// [`with_exec_option`] for a statement that runs on `holder`, the loan of
/// the session `session_of` names.
fn with_exec_option_of<H, T>(
    holder: &mut H,
    session_of: impl Fn(&mut H) -> &mut Session,
    option: &tidb_sqlexec::ExecOption,
    run: impl FnOnce(&mut H) -> Result<T, tidb_sqlexec::SqlExecError>,
) -> Result<T, tidb_sqlexec::SqlExecError> {
    let session = session_of(holder);
    use tidb_vardef::tidb_vars::{
        TIDB_ANALYZE_VERSION, TIDB_ENABLE_ANALYZE_SNAPSHOT, TIDB_PARTITION_PRUNE_MODE, TIDB_SNAPSHOT,
    };
    let set = |session: &mut Session, name: &str, value: String| {
        session
            .set_session_sys_var(name, value)
            .map_err(|error| -> tidb_sqlexec::SqlExecError { Box::new(error.to_mysql_error()) })
    };
    let previous = |session: &Session, name: &str| session.vars.get_system(name).unwrap_or_default();
    let original_snapshot = (option.use_cur_session && option.snapshot_ts != 0)
        .then(|| (session.vars.save_snapshot_state(), session.snapshot_schema.clone()));
    let original_ruv2 = session.last_ruv2_metrics.clone();
    let original_observation = if option.use_cur_session { session.statement_observation.take() } else { None };
    // The enclosing statement's pending fold warnings stay its own: Go runs
    // the restricted statement under a statement context of its own.
    let _own_fold_warnings = tidb_context::fold_warnings::OwnFoldWarnings::new();
    let prev_stats_ver = previous(session, TIDB_ANALYZE_VERSION);
    let prev_analyze_snapshot = previous(session, TIDB_ENABLE_ANALYZE_SNAPSHOT);
    let prev_prune_mode = previous(session, TIDB_PARTITION_PRUNE_MODE);
    let applied = (|| {
        if option.snapshot_ts != 0 {
            set(session, TIDB_SNAPSHOT, option.snapshot_ts.to_string())?;
        }
        if option.analyze_ver != 0 {
            set(session, TIDB_ANALYZE_VERSION, option.analyze_ver.to_string())?;
        }
        if let Some(analyze_snapshot) = option.analyze_snapshot {
            set(session, TIDB_ENABLE_ANALYZE_SNAPSHOT, if analyze_snapshot { "ON" } else { "OFF" }.to_owned())?;
        }
        session.vars.enable_ddl_analyze_exec_opt = option.enable_ddl_analyze;
        if !option.partition_prune_mode.is_empty() {
            set(session, TIDB_PARTITION_PRUNE_MODE, option.partition_prune_mode.clone())?;
        }
        Ok(())
    })();
    let started = std::time::Instant::now();
    let result = applied.and_then(|()| {
        tidb_metrics::session::RESTRICTED_SQL_TOTAL.inc();
        run(holder)
    });
    let session = session_of(holder);
    // Go `ExecRestrictedSQL`: a restricted operation that answered its rows
    // is one `internal` sample in both duration histograms, under the
    // session's database labels (its statement's tables are not kept here:
    // with Status.RecordDBLabel on, the current database labels it).
    if result.is_ok() {
        let cost = started.elapsed().as_secs_f64();
        let record_db_label =
            tidb_config::config_tree::config::get_global_config().status.record_db_label;
        let resource_group = session.active_resource_group().to_owned();
        for db in tidb_metrics::metricsutil::get_db_names(record_db_label, [], &session.vars.current_db) {
            for histogram in [
                &*tidb_metrics::server::QUERY_DURATION_HISTOGRAM,
                &*tidb_metrics::server::COMMAND_DURATION_HISTOGRAM,
            ] {
                histogram
                    .with_label_values(&["internal", &db, &resource_group])
                    .observe(cost);
            }
        }
    }
    for (name, value) in [
        (TIDB_ANALYZE_VERSION, prev_stats_ver),
        (TIDB_ENABLE_ANALYZE_SNAPSHOT, prev_analyze_snapshot),
        (TIDB_PARTITION_PRUNE_MODE, prev_prune_mode),
    ]
    .into_iter()
    // Go `getInternalSession`'s clean clears the snapshot of the borrowed
    // session; the current session gets its own state back below.
    .chain((!option.use_cur_session).then(|| (TIDB_SNAPSHOT, String::new())))
    {
        if let Err(error) = set(session, name, value) {
            tidb_logutil::bg_logger().error(
                "restore restricted SQL session variable error",
                &[tidb_log::Field::new("error", tidb_log::Value::Str(error.to_string()))],
            );
        }
    }
    if option.use_cur_session {
        if let Some((state, schema)) = original_snapshot {
            session.vars.restore_snapshot_state(state);
            session.snapshot_schema = schema;
        }
        session.last_ruv2_metrics = original_ruv2;
        session.statement_observation = original_observation;
    }
    result
}

/// Go `ExecuteInternal(ctx, sql)`: the session takes the request source
/// `ctx` carries and runs the statement as restricted SQL (Go sets
/// `InRestrictedSQL` for the call and restores it), answering the drained
/// rows with their result fields. Every internal execution on a store
/// session goes through here.
pub(crate) fn execute_internal_under(
    session: &mut Session,
    context: &dyn tidb_sqlexec::ExecutionContext,
    sql: &str,
) -> Result<
    (
        Vec<Vec<tidb_datatype::Datum>>,
        Vec<tidb_resolve::ResultFieldRef>,
    ),
    tidb_sqlexec::SqlExecError,
> {
    if let Some(source) = sessions::context_request_source(context) {
        session.set_internal_request_source(&source.source_type);
    }
    let _caller = sessions::enter_caller(session, context)?;
    let restricted = std::mem::replace(&mut session.vars.restricted_sql, true);
    let result = session.node_conn().execute_internal_fields_under(sessions::context_trace(context), sql, sessions::stats_result_fields);
    session.vars.restricted_sql = restricted;
    result.map_err(tidb_sqlexec::SqlExecError::from)
}

/// [`tidb_sqlexec::sql_with_params`] as a SQL executor's result.
pub(crate) fn sql_with_params<'a>(
    sql: &'a str,
    arguments: &[tidb_sqlescape::SqlArg<'_>],
) -> Result<std::borrow::Cow<'a, str>, tidb_sqlexec::SqlExecError> {
    Ok(tidb_sqlexec::sql_with_params(sql, arguments)?)
}

impl crate::user_table::AccountSqlSession for AccountSystemSession {
    fn execute(
        &mut self,
        sql: &str,
        ctx: Option<crate::user_table::StatementCtxDetails>,
    ) -> Result<Vec<Vec<tidb_datatype::Datum>>, tidb_driver_error::DriverError> {
        if let Some(ctx) = ctx {
            self.0.enter_statement_ctx(ctx);
        }
        self.0
            .node_conn()
            .execute_internal(sql)
            .map_err(tidb_driver_error::DriverError::from)
    }
}

/// The cluster sysvar writer as the session's [`SysvarService`], the
/// writes on the domain's internal sessions (Go `ExecRestrictedSQL`).
///
/// [`SysvarService`]: crate::stored_state_service::SysvarService
pub(crate) struct ClusterSysvarService {
    pub(crate) writer: Arc<dyn ClusterSysvarWriter>,
    pub(crate) domain: Weak<Domain>,
}

struct ClusterPendingSysvarChange {
    pending: Box<dyn tidb_domain_core::cluster_sysvar_seam::PendingSysvarChange>,
    domain: Weak<Domain>,
}

impl crate::stored_state_service::SysvarService for ClusterSysvarService {
    fn begin(
        &self,
    ) -> Result<Box<dyn crate::stored_state_service::PendingSysvarChange>, tidb_driver_error::DriverError>
    {
        let pending = self
            .writer
            .begin()
            .map_err(tidb_driver_error::DriverError::unsupported)?;
        Ok(Box::new(ClusterPendingSysvarChange {
            pending,
            domain: self.domain.clone(),
        }))
    }
}

impl crate::stored_state_service::PendingSysvarChange for ClusterPendingSysvarChange {
    fn table(&self) -> GlobalSysvars {
        self.pending.table()
    }

    fn commit(self: Box<Self>, name: &str, stored: &str) -> Result<(), tidb_driver_error::DriverError> {
        let pool = self
            .domain
            .upgrade()
            .map(|domain| domain.advanced_sys_session_pool());
        self.pending
            .commit(
                name,
                stored,
                &tidb_domain_core::sys_session::StatsPool {
                    session_pool: pool.as_ref(),
                },
            )
            .map_err(tidb_driver_error::DriverError::from)
    }
}

struct ClusterDdlService {
    ddl: Arc<dyn ClusterDdl>,
    /// The node's latest schema (Go the DDL's `infoCache.GetLatest()`).
    catalog: Arc<InfoCache>,
    /// The domain whose system sessions the job commands run on.
    domain: Weak<Domain>,
}

impl tidb_executor::ddl_exec::DdlService for ClusterDdlService {
    fn set_tiflash_replica(
        &self,
        schema: &str,
        table: &str,
        count: u64,
        labels: &[String],
        context: &tidb_sessionctx::StmtContext,
    ) -> Result<tidb_ddl::real_tikv_ddl::ClusterDdlReport, tidb_driver_error::DriverError> {
        self.ddl
            .alter_table_set_tiflash_replica(
                schema,
                table,
                count,
                labels,
                false,
                false,
                &(Arc::new(context.clone()) as tidb_ddl::cluster_ddl::DdlContext),
            )
            .map_err(tidb_driver_error::DriverError::from)
    }

    fn create_view(
        &self,
        schema: &str,
        name: &str,
        or_replace: bool,
        info: &tidb_model::TableInfo,
        context: &tidb_sessionctx::StmtContext,
    ) -> Result<tidb_ddl::real_tikv_ddl::ClusterDdlReport, tidb_driver_error::DriverError> {
        self.ddl
            .create_view(schema, name, or_replace, info, context)
            .map_err(tidb_driver_error::DriverError::from)
    }

    fn do_ddl_job_wrapper(
        &self,
        context: &tidb_sessionctx::StmtContext,
        job: tidb_ddl::JobWrapper,
    ) -> Result<tidb_ddl::real_tikv_ddl::ClusterDdlReport, tidb_driver_error::DriverError> {
        self.ddl
            .do_ddl_job_wrapper(context, job)
            .map_err(tidb_driver_error::DriverError::from)
    }

    fn store_name(&self) -> &'static str {
        self.ddl.store_name()
    }

    fn create_materialized_view_shadow_table(
        &self,
        schema_id: i64,
        schema_name: &str,
        shadow: tidb_model::TableInfo,
        context: &tidb_sessionctx::StmtContext,
    ) -> Result<tidb_ddl::real_tikv_ddl::ClusterDdlReport, tidb_driver_error::DriverError> {
        self.ddl
            .create_materialized_view_shadow_table(schema_id, schema_name, shadow, context)
            .map_err(tidb_driver_error::DriverError::from)
    }

    fn drop_materialized_view_shadow_table(
        &self,
        schema_name: &str,
        shadow_name: &str,
        context: &tidb_sessionctx::StmtContext,
    ) -> Result<tidb_ddl::real_tikv_ddl::ClusterDdlReport, tidb_driver_error::DriverError> {
        self.ddl
            .drop_materialized_view_shadow_table(schema_name, shadow_name, context)
            .map_err(tidb_driver_error::DriverError::from)
    }

    fn refresh_materialized_view_complete_out_of_place_cutover(
        &self,
        schema_id: i64,
        schema_name: &str,
        view_name: &str,
        args: tidb_model::RefreshMaterializedViewCompleteOutOfPlaceCutoverArgs,
        context: &tidb_sessionctx::StmtContext,
    ) -> Result<tidb_ddl::real_tikv_ddl::ClusterDdlReport, tidb_driver_error::DriverError> {
        self.ddl
            .refresh_materialized_view_complete_out_of_place_cutover(schema_id, schema_name, view_name, args, context)
            .map_err(tidb_driver_error::DriverError::from)
    }

    fn execute_ddl(
        &self,
        statement: &Stmt,
        current_db: &str,
        context: &tidb_sessionctx::StmtContext,
    ) -> Result<tidb_ddl::real_tikv_ddl::ClusterDdlReport, tidb_driver_error::DriverError> {
        let context: tidb_ddl::cluster_ddl::DdlContext = Arc::new(context.clone());
        self.ddl
            .execute_ddl(statement, current_db, &context)
            .map_err(tidb_driver_error::DriverError::from)
    }

    fn alter_ddl_job(
        &self,
        plan: &tidb_planner::common_plans::AlterDdlJob,
    ) -> Result<(), tidb_driver_error::DriverError> {
        let domain = self.domain.upgrade().ok_or_else(|| {
            tidb_driver_error::DriverError::unsupported("the node's domain is closed")
        })?;
        let mut session = domain
            .open_system_session()
            .map_err(tidb_driver_error::DriverError::from)?;
        // Go `AlterDDLJobExec.Open` releases its system session under
        // `kv.WithInternalSourceType(ctx, kv.InternalTxnDDL)`.
        session.set_internal_request_source(tidb_kv::INTERNAL_TXN_DDL);
        let sess = crate::ddl_session_pool::ddl_session(session, domain.global_vars.clone());
        tidb_executor::operate_ddl_jobs::process_alter_ddl_job_config(
            &sess,
            plan.job_id,
            &plan.options,
        )
        .map_err(tidb_driver_error::DriverError::Mysql)
    }

    fn command_ddl_jobs(
        &self,
        kind: tidb_ast::AdminDdlJobControlKind,
        job_ids: &[i64],
    ) -> Result<Vec<Option<String>>, tidb_driver_error::DriverError> {
        use tidb_ddl::job_control;
        let domain = self.domain.upgrade().ok_or_else(|| {
            tidb_driver_error::DriverError::unsupported("the node's domain is closed")
        })?;
        let mut session = domain
            .open_system_session()
            .map_err(tidb_driver_error::DriverError::from)?;
        // Go `CommandDDLJobsExec`'s system session runs under
        // `kv.WithInternalSourceType(ctx, kv.InternalTxnDDL)`.
        session.set_internal_request_source(tidb_kv::INTERNAL_TXN_DDL);
        let sess = crate::ddl_session_pool::ddl_session(session, domain.global_vars.clone());
        let process: job_control::JobCommand = match kind {
            tidb_ast::AdminDdlJobControlKind::Cancel => job_control::cancel_running_job,
            tidb_ast::AdminDdlJobControlKind::Pause => job_control::pause_running_job,
            tidb_ast::AdminDdlJobControlKind::Resume => job_control::resume_paused_job,
        };
        let errs = job_control::process_jobs(
            process,
            &sess,
            job_ids,
            tidb_model::AdminCommandOperator::BY_END_USER,
        )
        .map_err(tidb_driver_error::DriverError::Mysql)?;
        Ok(errs
            .into_iter()
            .map(|err| err.map(|err| err.to_string()))
            .collect())
    }

    fn check_cached_table_ddl(
        &self,
        stmt: &Stmt,
        current_db: &str,
    ) -> Result<(), tidb_driver_error::DriverError> {
        tidb_ddl::cluster_ddl::cached_table::check_cached_table_ddl(
            &self.catalog.get_latest(),
            current_db,
            stmt,
        )
        .map_err(tidb_driver_error::DriverError::Mysql)
    }

    fn tiflash_store_count(&self) -> Result<u64, String> {
        self.ddl.tiflash_store_count().map_err(|error| error.message)
    }
}


/// Spawns the TiFlash replica availability poller over the node's catalog
/// watch and DDL executor; it reaches PD through the TiFlash replica manager
/// the node installed over the store's PD HTTP client (Go
/// `initTiFlashReplicaManager` over `is.pdHTTPCli`). A store without a PD
/// HTTP client simply never flips availability; the read path answers
/// accordingly.
#[must_use]
pub fn build_tiflash_replica_poll(
    catalog: std::sync::Arc<tidb_infoschema_issyncer::catalog_watch::InfoCache>,
    pd_http_client: Option<tikv_client::pd_http::Client>,
    ddl: Arc<dyn tidb_ddl::tiflash_replica_manager::TiFlashReplicaControl>,
    scope: tidb_ddl::tiflash_replica_manager::KeyspaceScope,
) -> Option<tidb_ddl::tiflash_replica_manager::TiFlashReplicaPoller> {
    pd_http_client?;
    Some(tidb_ddl::tiflash_replica_manager::TiFlashReplicaManager::new(catalog, ddl).in_keyspace(scope).spawn())
}

#[cfg(test)]
mod tests;

mod login_policy;
mod settings;

/// Go `ExecuteInternal(ctx, ...)` before the statement: `ctx`'s request
/// source, and its cancellation until the guard drops.
pub(crate) fn prepare_restricted_caller(
    session: &mut Session,
    context: &dyn tidb_sqlexec::ExecutionContext,
) -> tidb_sqlexec::Result<Option<tidb_variable::mem_quota::CallerContext>> {
    if let Some(source) = sessions::context_request_source(context) {
        session.set_internal_request_source(&source.source_type);
    }
    sessions::enter_caller(session, context)
}

/// A traced statement's record set as Go's `drainRecordSet` pulls it.
struct TraceChildQuery<'a>(QueryResult<'a>);

impl tidb_executor::trace::TraceChildRows for TraceChildQuery<'_> {
    fn next_batch(&mut self) -> Result<usize, tidb_executor::trace::TraceChildError> {
        self.0
            .source()
            .next_batch(1024)
            .map(|batch| batch.len())
            .map_err(|failure| tidb_executor::trace::TraceChildError { code: failure.code, message: failure.message })
    }
}

impl tidb_executor::trace::TraceExecSession for ClusterServerSession<'_> {
    /// Go `executeChild`'s `ExecuteStmt`: the statement's own route on this
    /// connection, a query opened as the record set `drainRecordSet` pulls.
    fn execute_child(
        &mut self,
        sql: &str,
        stmt: &Stmt,
    ) -> Result<tidb_executor::trace::TraceChild<'_>, tidb_executor::trace::TraceChildError> {
        let child_error = |failure: MysqlError| tidb_executor::trace::TraceChildError {
            code: failure.code,
            message: failure.message,
        };
        match self.run_statement(sql, stmt, false).map_err(child_error)? {
            Executed::Done(outcome) => Ok(tidb_executor::trace::TraceChild::Done(outcome.affected_rows)),
            Executed::Query(execute_stmt) => {
                let opened = self.reborrow().open_query(sql, stmt);
                drop(execute_stmt);
                Ok(tidb_executor::trace::TraceChild::Rows(Box::new(TraceChildQuery(opened.map_err(child_error)?))))
            }
            Executed::Trace => Ok(tidb_executor::trace::TraceChild::Rows(Box::new(TraceChildQuery(
                self.reborrow().execute_trace(sql, stmt).map_err(child_error)?,
            )))),
        }
    }
}

/// Go `StatementContext.RedactExecError` of a statement that redacts its
/// diagnostics, over the error the session reports.
fn redact_query_error(error: MysqlError) -> MysqlError {
    tidb_executor::adapter::redact_mysql_error(error.clone()).unwrap_or(error)
}

#[cfg(test)]
mod schema_pin_tests {
    use super::NodeSchemaPins;
    use crate::txn_manager::SchemaPins;
    use std::sync::Arc;

    /// Every statement pins the schema: once a session holds its slot, a pin
    /// and its release take the slot's lock alone, not a read of the
    /// registry every connection shares.
    #[test]
    fn a_session_pins_its_schema_without_the_shared_registry() {
        let registry = Arc::new(tidb_ddl::schema_sync::SchemaPinRegistry::default());
        let pins = NodeSchemaPins::new(Arc::clone(&registry));
        drop(pins.hold(7, 1));
        let before = tidb_goruntime::lock_count::thread_locks();
        drop(pins.hold(7, 2));
        assert_eq!(tidb_goruntime::lock_count::thread_locks() - before, 2, "the slot's hold and release");
    }
}
