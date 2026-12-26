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

//! The session API the MySQL front end drives: Go `session.Session` (the
//! query interface a connection holds) with its result sets, prepared
//! statements and cancellation carriers.



use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use tidb_goruntime::sync::Mutex;

use tidb_ast::Stmt;
use tidb_executor::adapter::ResultFieldMetadata;

use crate::domain::configured_user_store::AuthenticatedIdentity;
use crate::domain::resultset_source::ResultSetSource;
use tidb_variable::wire_status::WireStatus;
use tidb_sessmgr::ProcessKillTarget;



/// A backend query that can be interrupted during forced connection drain.
pub trait ActiveQueryCancellation: Send + Sync {
    /// Fires the query's canonical cancellation carrier.
    fn cancel(&self);

    /// Fires it with a watchdog's own kill signal (Go server `killQuery`).
    fn cancel_with(&self, signal: tidb_sqlkiller::KillSignal) {
        let _ = signal;
        self.cancel();
    }

    /// Fires it because the server closed the connection (Go
    /// `KillAllConnections`).
    fn shutdown(&self) {
        self.cancel();
    }
}

impl ActiveQueryCancellation for tidb_variable::mem_quota::CommandCancellation {
    fn cancel(&self) {
        tidb_variable::mem_quota::CommandCancellation::cancel(self);
    }

    fn cancel_with(&self, signal: tidb_sqlkiller::KillSignal) {
        tidb_variable::mem_quota::CommandCancellation::cancel_with(self, signal);
    }

    fn shutdown(&self) {
        tidb_variable::mem_quota::CommandCancellation::shutdown(self);
    }
}

#[derive(Default)]
struct ConnectionCancellationState {
    requested: bool,
    /// Go `connStatusShutdown`: the server closed the connection.
    shutdown: bool,
    generation: u64,
    active: Option<Arc<dyn ActiveQueryCancellation>>,
}

/// Cloneable connection-local registry for the currently active query.
#[derive(Clone, Default)]
pub struct ConnectionCancellation {
    state: Arc<Mutex<ConnectionCancellationState>>,
}

impl std::fmt::Debug for ConnectionCancellation {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ConnectionCancellation")
            .finish_non_exhaustive()
    }
}

impl ConnectionCancellation {
    /// Installs one query cancellation and returns its generation lease.
    pub fn install(
        &self,
        cancellation: Arc<dyn ActiveQueryCancellation>,
    ) -> QueryCancellationLease {
        let (generation, requested, shutdown) = {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            state.generation = state.generation.wrapping_add(1);
            let generation = state.generation;
            let requested = state.requested;
            state.active = Some(Arc::clone(&cancellation));
            (generation, requested, state.shutdown)
        };
        if shutdown {
            cancellation.shutdown();
        } else if requested {
            cancellation.cancel();
        }
        QueryCancellationLease {
            connection: self.clone(),
            generation,
        }
    }

    /// Go `KillAllConnections` for this connection: the server closes it and
    /// interrupts its running statement.
    pub fn cancel(&self) {
        if let Some(active) = self.request_cancel(true) {
            active.shutdown();
        }
    }

    /// Go `Server.kill` of the connection: a client's `KILL` ends it.
    fn kill(&self) {
        if let Some(active) = self.request_cancel(false) {
            active.cancel();
        }
    }

    /// Latches the request for the connection's later statements; the
    /// statement running now is returned to be interrupted.
    fn request_cancel(&self, shutdown: bool) -> Option<Arc<dyn ActiveQueryCancellation>> {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        state.requested = true;
        state.shutdown |= shutdown;
        state.active.clone()
    }

    /// Cancels only the statement running right now, leaving the connection
    /// able to run the next one -- Go's `KILL QUERY`, which differs from
    /// forced drain exactly in that it does not latch the request.
    fn cancel_current_query(&self) {
        self.cancel_current_query_with(tidb_sqlkiller::KillSignal::QueryInterrupted);
    }

    /// [`Self::cancel_current_query`] with the signal the statement observes.
    fn cancel_current_query_with(&self, signal: tidb_sqlkiller::KillSignal) {
        let active = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .active
            .clone();
        if let Some(active) = active {
            active.cancel_with(signal);
        }
    }

    /// Whether the connection was cancelled.
    pub fn is_cancelled(&self) -> bool {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .requested
    }

    fn clear(&self, generation: u64) {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if state.generation == generation {
            state.active = None;
        }
    }
}

/// Cloneable handle that ends one connection, as Go's `KILL` /
/// `KILL CONNECTION` does.
///
/// Two things have to happen for a connection to actually go away: its
/// command loop must stop serving further commands, and a connection blocked
/// reading its NEXT command must wake up. The flag does the first and the
/// server's wake -- its socket's shutdown -- the second, which is how Go's
/// `killConn` ends a session it is not currently executing anything for.
#[derive(Clone, Default)]
pub struct ConnectionClose {
    closed: Arc<AtomicBool>,
    wake: Option<Arc<dyn Fn(&str) + Send + Sync>>,
}

impl std::fmt::Debug for ConnectionClose {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ConnectionClose")
            .field("closed", &self.closed)
            .finish_non_exhaustive()
    }
}

impl ConnectionClose {
    /// Binds the handle to the server's wake for the connection: Go's
    /// `killConn` closing `cc.bufReadConn`. The wake receives Go
    /// `Server.kill`'s `normalCloseMsg`, empty when the kill carries none.
    pub fn with_wake(wake: impl Fn(&str) + Send + Sync + 'static) -> Self {
        Self {
            closed: Arc::new(AtomicBool::new(false)),
            wake: Some(Arc::new(wake)),
        }
    }

    /// Marks the connection closed and wakes it if it is waiting for its next
    /// command. The current command still finishes; the loop exits after it.
    pub fn request(&self) {
        self.request_with_normal_close_msg("");
    }

    /// [`Self::request`] carrying the reason the connection counts as
    /// normally closed (Go `Server.KillWithNormalCloseMsg`).
    pub fn request_with_normal_close_msg(&self, normal_close_msg: &str) {
        self.closed.store(true, Ordering::Release);
        if let Some(wake) = &self.wake {
            wake(normal_close_msg);
        }
    }

    /// Whether a `KILL` has ended this connection.
    #[must_use]
    pub fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }
}

/// The [`ProcessKillTarget`] a server connection registers in the process
/// list: `KILL QUERY` cancels the running statement through the same carrier
/// forced drain uses, and `KILL` also ends the connection.
pub struct ConnectionKillTarget {
    cancellation: ConnectionCancellation,
    close: ConnectionClose,
}

impl ConnectionKillTarget {
    /// The kill target of one authenticated connection.
    #[must_use]
    pub const fn new(cancellation: ConnectionCancellation, close: ConnectionClose) -> Self {
        Self {
            cancellation,
            close,
        }
    }
}

impl ProcessKillTarget for ConnectionKillTarget {
    fn cancel_query(&self) {
        self.cancellation.cancel_current_query();
    }

    fn cancel_query_with(&self, signal: tidb_sqlkiller::KillSignal) {
        self.cancellation.cancel_current_query_with(signal);
    }

    fn kill_connection(&self) {
        self.cancellation.kill();
        self.close.request();
    }

    fn kill_connection_with_normal_close_msg(&self, normal_close_msg: &str) {
        self.cancellation.kill();
        self.close.request_with_normal_close_msg(normal_close_msg);
    }
}

/// RAII registration for one active query cancellation generation.
pub struct QueryCancellationLease {
    connection: ConnectionCancellation,
    generation: u64,
}

impl Drop for QueryCancellationLease {
    fn drop(&mut self) {
        self.connection.clear(self.generation);
    }
}





/// A lazy query result owned by one worker-local session.
pub struct QueryResult<'a> {
    source: BoxedResultSetSource<'a>,
    cursor_materialization: Option<CursorMaterializationAuthority>,
    /// Fallback values for eager sources. Lazy sources supply live statement
    /// state at each metadata/terminal boundary through ResultSetSource.
    warnings: u16,
    status: WireStatus,
    /// Statement affected-row value carried by a deprecated-EOF OK packet.
    affected_rows: u64,
    /// Statement last-insert-id value carried by a deprecated-EOF OK packet.
    last_insert_id: u64,
    /// Statement informational text carried by a deprecated-EOF OK packet.
    info: Vec<u8>,
}

/// Typed statement policy retained only when a prepared cursor materializes
/// this result after execution.
pub struct CursorMaterializationAuthority {
    /// The TSO the statement read at.
    pub current_tso: Option<tidb_exprctx::CurrentTso>,
    /// Keeps the statement's start TS from GC while the cursor reads.
    pub start_ts_guard: Option<Arc<tidb_kv::StartTsGuard>>,
    /// The result's column types.
    pub field_types: Arc<[tidb_datatype::FieldType]>,
    /// Go `SessionVars.InitChunkSize`.
    pub init_chunk_size: usize,
    /// Go `SessionVars.MaxChunkSize`.
    pub max_chunk_size: usize,
    /// The statement's memory tracker.
    pub memory: tidb_executor::StatementMemory,
}

#[derive(Clone, Debug)]
enum PreparedDefinition {
    Text,
    TransactionControl(Arc<Stmt>),
    /// A statement EXECUTE routes by its text and compiles afresh.
    Routed(crate::PreparedAst),
    Planned(crate::PreparedAst),
}

/// A connection-owned prepared statement.
///
/// Ordinary statements retain the session-owned parsed definition and bind
/// current values per EXECUTE. Transaction control reuses its parsed node.
#[derive(Clone, Debug)]
pub struct PreparedGeneral {
    /// The text with Go `PlanCacheStmt.NormalizedSQL` and `SQLDigest`,
    /// computed once at PREPARE and shared with every execute's observation.
    source: Arc<tidb_sessionctx::StatementSource>,
    parameter_count: usize,
    result_fields: Vec<ResultFieldMetadata>,
    definition: PreparedDefinition,
}

impl PreparedGeneral {
    /// Creates one from its statement text and the metadata a PREPARE reports.
    #[must_use]
    pub fn new(sql: String, parameter_count: usize, result_fields: Vec<ResultFieldMetadata>) -> Self {
        let (normalized, digest) = tidb_parser::normalize_digest(&sql);
        Self {
            source: Arc::new(tidb_sessionctx::StatementSource::new(sql.into(), normalized.into(), digest)),
            parameter_count,
            result_fields,
            definition: PreparedDefinition::Text,
        }
    }

    /// Retains the control node parsed with the PREPARE-time SQL mode.
    pub(super) fn with_transaction_control(sql: &str, stmt: Stmt) -> Self {
        Self {
            definition: PreparedDefinition::TransactionControl(Arc::new(stmt)),
            ..Self::new(sql.to_owned(), 0, Vec::new())
        }
    }

    pub(super) fn transaction_control(&self) -> Option<&Stmt> {
        match &self.definition {
            PreparedDefinition::TransactionControl(stmt) => Some(stmt),
            _ => None,
        }
    }

    /// Retains the session's prepared definition and its cache lifecycle.
    #[must_use]
    pub fn with_prepared_ast(
        prepared_ast: crate::PreparedAst,
        result_fields: Vec<ResultFieldMetadata>,
    ) -> Self {
        let (normalized, digest) = tidb_parser::normalize_digest(prepared_ast.sql());
        Self {
            source: Arc::new(tidb_sessionctx::StatementSource::new(prepared_ast.sql().into(), normalized.into(), digest)),
            parameter_count: prepared_ast.parameter_count(),
            result_fields,
            definition: PreparedDefinition::Planned(prepared_ast),
        }
    }

    /// Retains the definition of a statement that has no plan to keep.
    pub(super) fn with_routed_ast(prepared_ast: crate::PreparedAst) -> Self {
        Self {
            definition: PreparedDefinition::Routed(prepared_ast.clone()),
            ..Self::with_prepared_ast(prepared_ast, Vec::new())
        }
    }

    /// The definition [`Self::with_routed_ast`] retained.
    pub(super) fn routed_ast(&self) -> Option<&crate::PreparedAst> {
        match &self.definition {
            PreparedDefinition::Routed(prepared) => Some(prepared),
            _ => None,
        }
    }

    /// Go `PlanCacheStmt.StmtCacheable = cacheable` on the session's
    /// prepared definition.
    pub fn set_stmt_cacheable(&mut self, cacheable: bool) {
        if let PreparedDefinition::Planned(prepared) = &mut self.definition {
            prepared.set_stmt_cacheable(cacheable);
        }
    }

    /// The statement text, whose markers an execute binds.
    #[must_use]
    pub fn sql(&self) -> &std::sync::Arc<str> {
        &self.source.sql
    }

    /// The digest of [`Self::sql`], fixed at PREPARE.
    #[must_use]
    pub fn digest(&self) -> &Arc<str> {
        self.source.digest.shared_str()
    }

    /// The text, its normalized form and its digest, fixed at PREPARE.
    #[must_use]
    pub fn source(&self) -> &Arc<tidb_sessionctx::StatementSource> {
        &self.source
    }

    /// Positional markers the execute packet must supply.
    #[must_use]
    pub fn parameter_count(&self) -> usize {
        self.parameter_count
    }

    /// Result metadata sent at prepare time; empty for a statement that
    /// answers with an OK packet.
    #[must_use]
    pub fn result_fields(&self) -> &[ResultFieldMetadata] {
        &self.result_fields
    }

    /// The planned query or DML template whose markers EXECUTE binds.
    #[must_use]
    pub fn template(&self) -> Option<&Stmt> {
        self.prepared_ast()
            .map(crate::PreparedAst::statement)
    }

    /// The session-owned prepared definition, when this is not a routed command.
    #[must_use]
    pub fn prepared_ast(&self) -> Option<&crate::PreparedAst> {
        match &self.definition {
            PreparedDefinition::Planned(prepared) => Some(prepared),
            _ => None,
        }
    }

    /// The immutable prepared SELECT cache descriptor.
    #[must_use]
    pub fn select_plan(&self) -> Option<std::sync::Arc<tidb_executor::PlanCacheStmt>> {
        self.prepared_ast()
            .and_then(crate::PreparedAst::select_plan)
    }

    /// [`Self::select_plan`], borrowed: an execution reads it in place.
    #[must_use]
    pub fn select_plan_ref(&self) -> Option<&std::sync::Arc<tidb_executor::PlanCacheStmt>> {
        self.prepared_ast()?.select_plan_ref()
    }

    /// [`Self::dml_plan`], borrowed: an execution reads it in place.
    #[must_use]
    pub fn dml_plan_ref(&self) -> Option<&std::sync::Arc<tidb_executor::PlanCacheStmt>> {
        self.prepared_ast()?.dml_plan_ref()
    }

    /// The immutable prepared DML plan.
    #[must_use]
    pub fn dml_plan(&self) -> Option<std::sync::Arc<tidb_executor::PlanCacheStmt>> {
        self.prepared_ast()
            .and_then(crate::PreparedAst::dml_plan)
    }
}

/// What executing a general prepared statement produced.
pub enum GeneralExecuteOutcome<'a> {
    /// A result set, streamed the same way a COM_QUERY result is.
    Rows(QueryResult<'a>),
    /// An OK packet's affected-row count and last insert id.
    Write(WriteOutcome),
}

use tidb_executor::ddl_exec::WriteOutcome;

impl<'a> QueryResult<'a> {
    /// Transfers one session-owned result source to the connection writer.
    #[must_use]
    pub fn new(source: Box<dyn ResultSetSource + 'a>) -> Self {
        Self {
            source: BoxedResultSetSource { inner: source },
            cursor_materialization: None,
            warnings: 0,
            status: WireStatus::AUTOCOMMIT,
            affected_rows: 0,
            last_insert_id: 0,
            info: Vec::new(),
        }
    }

    /// Attaches the exact typed policy captured inside the producing
    /// statement, before any `SET_VAR` overlay was restored.
    #[must_use]
    pub fn with_cursor_materialization(
        mut self,
        field_types: impl Into<Arc<[tidb_datatype::FieldType]>>,
        mut authority: crate::ResultMaterializationAuthority,
    ) -> Self {
        let current_tso = authority.take_current_tso();
        let start_ts_guard = authority.take_start_ts_guard();
        let (memory, init_chunk_size, max_chunk_size) = authority.into_parts();
        self.cursor_materialization = Some(CursorMaterializationAuthority {
            current_tso,
            start_ts_guard,
            field_types: field_types.into(),
            init_chunk_size,
            max_chunk_size,
            memory,
        });
        self
    }

    /// Takes the cursor authority exactly once. Ordinary result-set writers
    /// never call this and retain their existing source-only path.
    pub fn take_cursor_materialization(&mut self) -> Option<CursorMaterializationAuthority> {
        self.cursor_materialization.take()
    }

    /// Attaches the warning count AND the status word this statement's EOF
    /// packets carry.
    ///
    /// The two travel together deliberately: Go reads both off the session in
    /// the same breath (`ctx.WarningCount()` and `ctx.Status()`), and a session
    /// that remembers one but forgets the other is exactly how a stale
    /// `SERVER_STATUS_AUTOCOMMIT` reached the wire while a transaction was
    /// open. A session that never calls this has no transaction concept at all,
    /// which is what [`WireStatus::AUTOCOMMIT`] states.
    #[must_use]
    pub fn with_statement_status(mut self, warnings: u16, status: WireStatus) -> Self {
        self.warnings = warnings;
        self.status = status;
        self
    }

    /// Attaches the statement values Go's `writeEOF` forwards to its
    /// deprecated-EOF OK packet. Legacy EOF clients ignore these fields.
    #[must_use]
    pub fn with_statement_output(
        mut self,
        affected_rows: u64,
        last_insert_id: u64,
        info: Vec<u8>,
    ) -> Self {
        self.affected_rows = affected_rows;
        self.last_insert_id = last_insert_id;
        self.info = info;
        self
    }

    /// The status word for the EOF packets that frame this result set.
    #[must_use]
    pub fn wire_status(&self) -> WireStatus {
        self.source
            .statement_status()
            .map_or(self.status, |state| state.status)
    }

    /// The warning count for the EOF packets that frame this result set.
    #[must_use]
    pub fn warning_count(&self) -> u16 {
        self.source
            .statement_status()
            .map_or(self.warnings, |state| state.warnings)
    }

    /// Statement affected rows preserved for deprecated-EOF framing.
    #[must_use]
    pub fn affected_rows(&self) -> u64 {
        self.source
            .statement_status()
            .map_or(self.affected_rows, |state| state.affected_rows)
    }

    /// Statement last insert id preserved for deprecated-EOF framing.
    #[must_use]
    pub fn last_insert_id(&self) -> u64 {
        self.source
            .statement_status()
            .map_or(self.last_insert_id, |state| state.last_insert_id)
    }

    /// Statement info preserved for deprecated-EOF framing.
    #[must_use]
    pub fn info(&self) -> &[u8] {
        self.source
            .statement_status()
            .map_or(&self.info, |state| state.info)
    }

    /// Go `ResultSet.TryDetach`: see [`ResultSetSource::try_detach`].
    pub fn try_detach(&mut self) -> crate::domain::resultset_source::TryDetach {
        self.source.try_detach()
    }

    /// Returns the sole mutable result-set owner.
    pub fn source(&mut self) -> &mut BoxedResultSetSource<'a> {
        &mut self.source
    }

    /// Retains the process-list statement until this result set is finished.
    #[must_use]
    pub fn with_process_statement(
        self,
        statement: tidb_sessmgr::ProcessStatementGuard,
    ) -> Self {
        let Self {
            source,
            cursor_materialization,
            warnings,
            status,
            affected_rows,
            last_insert_id,
            info,
        } = self;
        Self {
            source: BoxedResultSetSource {
                inner: Box::new(ProcessTrackedResultSet {
                    inner: source.inner,
                    statement: Some(statement),
                }),
            },
            cursor_materialization,
            warnings,
            status,
            affected_rows,
            last_insert_id,
            info,
        }
    }
}

struct ProcessTrackedResultSet<'a> {
    inner: Box<dyn ResultSetSource + 'a>,
    statement: Option<tidb_sessmgr::ProcessStatementGuard>,
}

impl ResultSetSource for ProcessTrackedResultSet<'_> {
    fn statement_status(&self) -> Option<crate::domain::resultset_source::StatementStatus<'_>> {
        self.inner.statement_status()
    }
    fn new_chunk(&self) -> Option<tidb_chunk::chunk::Chunk> {
        self.inner.new_chunk()
    }
    fn new_write_chunk(&self) -> Option<tidb_chunk::chunk::Chunk> {
        self.inner.new_write_chunk()
    }
    fn next_chunk(
        &mut self,
        chunk: &mut tidb_chunk::chunk::Chunk,
    ) -> Result<(), tidb_terror::MysqlError> {
        self.inner.next_chunk(chunk)
    }
    fn field_types(&self) -> &[tidb_datatype::FieldType] {
        self.inner.field_types()
    }

    fn next_batch(
        &mut self,
        max_rows: usize,
    ) -> Result<Vec<Vec<tidb_datatype::Datum>>, tidb_terror::MysqlError> {
        self.inner.next_batch(max_rows)
    }

    fn fields(&mut self) -> Result<Vec<ResultFieldMetadata>, tidb_terror::MysqlError> {
        self.inner.fields()
    }
    fn column_infos(&self) -> Option<std::sync::Arc<crate::domain::resultset_source::ColumnInfoSlot>> {
        self.inner.column_infos()
    }

    fn finish(&mut self) -> Result<(), tidb_terror::MysqlError> {
        let result = self.inner.finish();
        self.statement.take();
        result
    }

    fn close(&mut self) -> Result<(), tidb_terror::MysqlError> {
        let result = self.inner.close();
        self.statement.take();
        result
    }

    fn add_write_sql_resp_duration(&mut self, duration: std::time::Duration) {
        self.inner.add_write_sql_resp_duration(duration);
    }


    fn try_detach(&mut self) -> crate::domain::resultset_source::TryDetach {
        let detached = self.inner.try_detach();
        // A detached statement is finished: Go's command ends with no
        // statement left running on the session.
        if !matches!(detached, crate::domain::resultset_source::TryDetach::NotDetached) {
            self.statement.take();
        }
        detached
    }
}

/// Sized adapter for a boxed worker-local result source.
pub struct BoxedResultSetSource<'a> {
    inner: Box<dyn ResultSetSource + 'a>,
}

impl ResultSetSource for BoxedResultSetSource<'_> {
    fn statement_status(&self) -> Option<crate::domain::resultset_source::StatementStatus<'_>> {
        self.inner.statement_status()
    }
    fn new_chunk(&self) -> Option<tidb_chunk::chunk::Chunk> {
        self.inner.new_chunk()
    }
    fn new_write_chunk(&self) -> Option<tidb_chunk::chunk::Chunk> {
        self.inner.new_write_chunk()
    }
    fn next_chunk(
        &mut self,
        chunk: &mut tidb_chunk::chunk::Chunk,
    ) -> Result<(), tidb_terror::MysqlError> {
        self.inner.next_chunk(chunk)
    }
    fn field_types(&self) -> &[tidb_datatype::FieldType] {
        self.inner.field_types()
    }

    fn next_batch(
        &mut self,
        max_rows: usize,
    ) -> Result<Vec<Vec<tidb_datatype::Datum>>, tidb_terror::MysqlError> {
        self.inner.next_batch(max_rows)
    }

    fn fields(&mut self) -> Result<Vec<ResultFieldMetadata>, tidb_terror::MysqlError> {
        self.inner.fields()
    }
    fn column_infos(&self) -> Option<std::sync::Arc<crate::domain::resultset_source::ColumnInfoSlot>> {
        self.inner.column_infos()
    }

    fn finish(&mut self) -> Result<(), tidb_terror::MysqlError> {
        self.inner.finish()
    }

    fn close(&mut self) -> Result<(), tidb_terror::MysqlError> {
        self.inner.close()
    }

    fn add_write_sql_resp_duration(&mut self, duration: std::time::Duration) {
        self.inner.add_write_sql_resp_duration(duration);
    }


    fn try_detach(&mut self) -> crate::domain::resultset_source::TryDetach {
        self.inner.try_detach()
    }
}

/// One authenticated connection's immutable session context.
#[derive(Clone, Debug)]
pub struct SessionContext {
    /// Server connection identity.
    pub connection_id: u64,
    /// Accepted peer: Go's `RemoteAddr` and `isUnixSocket`.
    pub peer_addr: crate::domain::peer_address::PeerAddress,
    /// Identity established by ordinary password verification or validated
    /// process-wide skip-grant admission.
    pub identity: AuthenticatedIdentity,
    /// Go `cc.capability`, which `OpenCtx` hands to `SetClientCapability`.
    pub client_capability: u32,
    /// Go `cc.tlsConn.ConnectionState()`, which `OpenCtx` hands to the
    /// session's `SetTLSState`: `None` for a connection without TLS.
    pub tls_state: Option<tidb_variable::vars::TlsConnectionState>,
    /// Go `mysql.CompressionNone` / `CompressionZlib` / `CompressionZstd`:
    /// the codec the connection switches to once the handshake OK is out,
    /// which the session records with `SetCompressionAlgorithm`.
    pub compression_algorithm: u8,
    /// Go `resp.ZstdLevel`, which `openSessionAndDoAuth` records with
    /// `SetCompressionLevel`.
    pub compression_level: i32,
    /// Forced-drain carrier on which the session registers each active query.
    pub cancellation: ConnectionCancellation,
    /// Handle a `KILL` uses to end this connection.
    pub close: ConnectionClose,
}

impl SessionContext {
    /// A session TiDB opens for itself: no client, no user.
    #[must_use]
    pub fn internal(connection_id: u64) -> Self {
        Self {
            connection_id,
            peer_addr: crate::domain::peer_address::PeerAddress::Tcp(std::net::SocketAddr::from(([127, 0, 0, 1], 0))),
            identity: AuthenticatedIdentity::internal(),
            client_capability: 0,
            tls_state: None,
            compression_algorithm: tidb_mysql::consts::CompressionNone,
            compression_level: 0,
            cancellation: ConnectionCancellation::default(),
            close: ConnectionClose::default(),
        }
    }
}

