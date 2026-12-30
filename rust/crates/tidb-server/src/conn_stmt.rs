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

//! Go `conn_stmt.go`: the binary protocol's prepared statements, and the
//! statements one connection holds.

use std::collections::HashMap;
use std::sync::Arc;

use tidb_ast::Stmt;
use tidb_mysql::consts::{ClientMultiStatements, CursorTypeReadOnly};
use tidb_param::PreparedValue;
use tidb_protocol::DEFAULT_MAX_ALLOWED_PACKET;
use tidb_session::domain::resultset_source::{ResultSetSource, TryDetach};
use tidb_terror::MysqlError;
use tidb_variable::wire_status::{SERVER_STATUS_CURSOR_EXISTS, SERVER_STATUS_LAST_ROW_SEND};

use crate::conn::{decode_client_sql, malformed_packet, ClientConn, MysqlConnectionError};
use crate::conn_stmt_retry::StmtRetrySafety;
use crate::connection_writers::{plain_mysql_error, prepared_parameter_column};
use crate::cursor_state::{CursorResultSet, CursorState, LazyCursorState};
use crate::driver::{QuerySession, QuerySessionFactory};
use crate::prepared_statement::{
    decode_prepared_statement_close, decode_prepared_statement_fetch, decode_prepared_statement_send_long_data,
    encode_prepared_statement_prepare_response, split_prepared_statement_execute, PreparedParameterType,
    PreparedParameterTypes, PreparedStatementError, 
};
use crate::resultset_writer::{write_column_info, write_result_set, ResultSetWriteError};
use crate::sql_node::{GeneralExecuteOutcome, PreparedGeneral};

/// The statement id a binary command starts with, 0 for a shorter one.
pub(crate) fn statement_id(data: &[u8]) -> u32 {
    data.first_chunk().map_or(0, |id| u32::from_le_bytes(*id))
}

/// Go `mysql.NewErr(mysql.ErrUnknownStmtHandler, …)`, naming the command with
/// the short token Go gives it.
fn unknown_stmt_handler(statement_id: u32, command: &str) -> MysqlError {
    plain_mysql_error(&tidb_mysql::errors::SqlError::new(
        tidb_mysql::errors::errcode::ErrUnknownStmtHandler,
        &[statement_id.to_string().into(), command.into()],
    ))
}

/// What one execution of a prepared statement left to answer, free of the
/// session's borrow.
enum Executed {
    /// No result set: an OK packet.
    Ok,
    /// The rows were written, or not whole.
    Rows(Result<(), ResultSetWriteError>),
    /// Go `stmt.StoreResultSet`: the cursor to open.
    Cursor(CursorResultSet),
    /// The lazy cursor's detached rows, with its chunk sizes.
    Detached(Box<dyn ResultSetSource>, (usize, usize)),
    /// The execution failed: Go annotates the error with the statement.
    Failed(MysqlError),
    /// The cursor failed to open: Go returns the error as it is.
    CursorFailed(MysqlError),
}

impl<F: QuerySessionFactory> ClientConn<'_, F> {
    /// Go `clientConn.HandleStmtPrepare`.
    pub(crate) fn handle_stmt_prepare(&mut self, data: &[u8]) -> Result<(), MysqlConnectionError> {
        self.commands.stmt_prepare_commands += 1;
        let sql = decode_client_sql(data, self.ctx().init_input_encoder().as_ref());
        let (encoder, framing) = (self.init_result_encoder(), self.framing());
        let ctx = self.ctx.as_mut().expect("an open session");
        let statement = ctx.prepare_general(&sql)?;
        let database = ctx
            .migration_session()
            .map(|session| {
                self.stmts.next_id = Some(session.allocate_prepared_statement_id());
                session.current_database().to_owned()
            })
            .unwrap_or_default();
        let columns = crate::column_convert::convert_column_infos(statement.result_fields().to_vec());
        let params = vec![prepared_parameter_column(); statement.parameter_count()];
        let statement_id = self.stmts.insert(statement).map_err(MysqlError::unknown)?;
        self.stmts.statements.get_mut(&statement_id).expect("just inserted").database = database;
        let packets = encode_prepared_statement_prepare_response(
            statement_id,
            &params,
            &columns,
            framing.result_set(ctx.wire_status(), ctx.warning_count(), encoder),
        )
        .map_err(|error| {
            drop(self.stmts.remove(statement_id, ctx));
            MysqlError::from(&error)
        })?;
        for packet in packets {
            self.pkt.write_packet(&packet)?;
        }
        self.flush()?;
        self.commands.stmt_prepare_successes += 1;
        Ok(())
    }

    /// Go `clientConn.handleStmtExecute`.
    #[inline(never)] // a frame of its own under the command loop
    pub(crate) fn handle_stmt_execute(&mut self, data: &[u8]) -> Result<(), MysqlConnectionError> {
        self.commands.stmt_execute_commands += 1;
        // The statement ID, the cursor flag and the iteration count.
        if data.len() < 9 {
            return Err(malformed_packet().into());
        }
        let statement_id = statement_id(data);
        let Some(statement) = self.stmts.statements.get_mut(&statement_id) else {
            return Err(unknown_stmt_handler(statement_id, "stmt_execute").into());
        };
        let sql_type = statement.metrics_label;
        self.query_sql_type = statement.query_sql_type;
        // The statement is immutable after PREPARE: the `Arc` ends the
        // registry's borrow without a copy of the syntax tree.
        let general = Arc::clone(&statement.statement);
        // The packet's flags, NULL bitmap and types come first: an error here
        // returns before `stmt.Reset()`, so the long data and the open cursor
        // survive it.
        let packet =
            split_prepared_statement_execute(data, general.parameter_count(), statement.parameter_types.as_deref())
                .map_err(|error| MysqlError::from(&error))?;
        if let PreparedParameterTypes::New(types) = packet.parameter_types() {
            statement.parameter_types = Some(types.clone());
        }
        let ctx = self.ctx.as_mut().expect("an open session");
        let long_data_error = statement.check_long_data_size(ctx);
        // Go reads `stmt.BoundParams()` and then calls `stmt.Reset()`
        // whatever happened, so a rejected execute consumes the long data and
        // closes the cursor.
        let bound_params = if statement.bound_params.iter().any(Option::is_some) {
            statement.bound_params.iter_mut().map(Option::take).collect()
        } else {
            Vec::new()
        };
        statement.clear_bound_params(ctx);
        drop(statement.cursor.take());
        if let Some(error) = long_data_error {
            return Err(self.annotate(statement_id, error));
        }
        let input_charset = ctx.init_input_encoder();
        let execute = match packet.decode_with_owned_bound_params(bound_params, input_charset.as_ref()) {
            Ok(execute) => execute,
            Err(error) => {
                drop(input_charset);
                let answer = MysqlError::from(&error);
                // Go `ExecBinaryParam` appends its error to the statement,
                // where a later OK packet counts it.
                if error == PreparedStatementError::MalformPacket {
                    ctx.record_parse_failure(&answer);
                }
                return Err(self.annotate(statement_id, answer));
            }
        };
        drop(input_charset);
        let use_cursor = execute.cursor_flags & CursorTypeReadOnly != 0;
        self.sql_type = sql_type;
        let expired_task_id = self.ctx().stmt_ctx_task_id();
        let result = self.execute_plan_cache_stmt(statement_id, &general, &execute.values, use_cursor);
        if self.events.extensions.has_stmt_event_listeners() {
            let error = result.as_ref().err().map(ToString::to_string);
            let ctx = self.ctx();
            // Go `onExtensionBinaryExecuteEnd`.
            ctx.on_extension_stmt_end(
                ctx.stmt_ctx_task_id() != expired_task_id,
                general.sql(),
                general.template(),
                Some((&general, &execute.values)),
                error.as_deref(),
            );
        }
        result
    }

    /// Go `clientConn.executePlanCacheStmt`.
    fn execute_plan_cache_stmt(
        &mut self,
        statement_id: u32,
        general: &PreparedGeneral,
        args: &[PreparedValue],
        use_cursor: bool,
    ) -> Result<(), MysqlConnectionError> {
        self.run_stmt_with_retry(true, |cc, tiflash_error| {
            let attempt = cc.execute_prepared_stmt_and_write_result(statement_id, general, args, use_cursor);
            if let Some(error) = tiflash_error {
                cc.ctx().append_statement_error(error);
            }
            attempt
        })
    }

    /// Go `clientConn.executePreparedStmtAndWriteResult`: one attempt, and
    /// whether another may follow its error.
    #[inline(never)] // the retry's closure holds none of it
    fn execute_prepared_stmt_and_write_result(
        &mut self,
        statement_id: u32,
        general: &PreparedGeneral,
        args: &[PreparedValue],
        use_cursor: bool,
    ) -> (StmtRetrySafety, Result<(), MysqlConnectionError>) {
        use StmtRetrySafety::{Safe, Unsafe};
        let ctx = self.ctx.as_mut().expect("an open session");
        if let Some(ast) = general.prepared_ast() {
            if let Err(error) = self.stmts.session_states_handler(ctx, ast.statement()) {
                return (Safe, Err(self.annotate(statement_id, error)));
            }
        }
        // The execute runs with the liveness probe when its prepared
        // statement would on the text protocol.
        let _connection_alive = general
            .template()
            .filter(|stmt| ctx.should_install_connection_alive(stmt))
            .and_then(|_| self.set_sql_killer_connection_alive());
        let (encoder, framing) = (self.init_result_encoder(), self.framing());
        let ctx = self.ctx.as_mut().expect("an open session");
        let lazy = use_cursor && ctx.enable_lazy_cursor_fetch();
        let executed = match ctx.execute_general(general, args) {
            Ok(GeneralExecuteOutcome::Rows(mut result)) if use_cursor => execute_with_cursor(&mut result, lazy),
            Ok(GeneralExecuteOutcome::Rows(mut result)) => {
                let options = framing.result_set_with_output(
                    result.wire_status(),
                    result.warning_count(),
                    result.affected_rows(),
                    result.last_insert_id(),
                    result.info().to_vec(),
                    encoder,
                );
                Executed::Rows(write_result_set(result.source(), &mut self.pkt.output, options, true))
            }
            Ok(GeneralExecuteOutcome::Write(_)) => Executed::Ok,
            Err(error) => Executed::Failed(error),
        };
        self.last_execute_ddl = false;
        let opened = match executed {
            Executed::Ok => {
                let answered = self.write_ok();
                if answered.is_ok() {
                    self.count_stmt_execute();
                }
                return (Unsafe, answered);
            }
            Executed::Rows(Ok(())) => {
                self.increment_warnings();
                self.count_stmt_execute();
                return (Unsafe, Ok(()));
            }
            Executed::Rows(Err(ResultSetWriteError { cause, retryable })) => {
                return (if retryable { Safe } else { Unsafe }, Err(self.annotate(statement_id, cause)));
            }
            Executed::Failed(error) => return (Safe, Err(self.annotate(statement_id, error))),
            Executed::CursorFailed(error) => Err(error),
            Executed::Cursor(cursor) => Ok(cursor),
            Executed::Detached(source, (capacity, max_chunk_size)) => {
                LazyCursorState::wrap_with_lazy_cursor(source, capacity, max_chunk_size).map(CursorResultSet::Lazy)
            }
        };
        let answered = opened
            .map_err(MysqlConnectionError::from)
            .and_then(|cursor| self.write_execute_result_with_cursor(statement_id, cursor));
        if answered.is_ok() {
            self.count_stmt_execute();
        }
        (Unsafe, answered)
    }

    fn count_stmt_execute(&mut self) {
        self.queries += 1;
        self.commands.stmt_execute_successes += 1;
    }

    /// Go `clientConn.writeExecuteResultWithCursor`: the columns, and an EOF
    /// that says the cursor is open. A cursor the client does not hear of is
    /// closed.
    fn write_execute_result_with_cursor(
        &mut self,
        statement_id: u32,
        cursor: CursorResultSet,
    ) -> Result<(), MysqlConnectionError> {
        let encoder = self.init_result_encoder();
        write_column_info(cursor.columns(), &encoder, &mut Vec::new(), |payload| self.pkt.write_packet(payload))?;
        self.write_eof(self.wire_status().with(SERVER_STATUS_CURSOR_EXISTS))?;
        self.flush()?;
        drop(self.stmts.open_cursor(statement_id, cursor));
        Ok(())
    }

    /// Go `clientConn.handleStmtFetch`.
    pub(crate) fn handle_stmt_fetch(&mut self, data: &[u8]) -> Result<(), MysqlConnectionError> {
        self.commands.stmt_fetch_commands += 1;
        if let Some(session) = self.ctx().migration_session() {
            session.reset_context_to_fetch();
        }
        let (statement_id, fetch_size) = decode_prepared_statement_fetch(data).map_err(|_| malformed_packet())?;
        let Some(statement) = self.stmts.get(statement_id).map(|entry| Arc::clone(&entry.statement)) else {
            return Err(self.annotate(statement_id, unknown_stmt_handler(statement_id, "stmt_fetch")));
        };
        let Some(mut cursor) = self.stmts.take_cursor(statement_id) else {
            let error = tidb_mysql::errors::SqlError::new(tidb_errno::errcode::ErrSpCursorNotOpen, &[]);
            return Err(self.annotate(statement_id, plain_mysql_error(&error)));
        };
        let _process_statement =
            self.ctx().migration_session().and_then(|session| session.enter_fetched_statement(&statement));
        let encoder = self.init_result_encoder();
        let status = self.wire_status();
        // Go `writeChunksWithFetchSize`.
        let fetched = cursor
            .write_fetch(&mut self.pkt.output, fetch_size, encoder)
            .map_err(MysqlConnectionError::from)
            .and_then(|end| {
                self.write_eof(if end {
                    status.with(SERVER_STATUS_LAST_ROW_SEND).without(SERVER_STATUS_CURSOR_EXISTS)
                } else {
                    status.with(SERVER_STATUS_CURSOR_EXISTS)
                })?;
                self.flush()?;
                Ok(end)
            });
        match fetched {
            Ok(false) => drop(self.stmts.open_cursor(statement_id, cursor)),
            // Go `stmt.Reset()`, once the rows are all sent or an error ends
            // them.
            _ => {
                drop(cursor);
                self.stmts.reset(statement_id, self.ctx.as_mut().expect("an open session"));
            }
        }
        fetched.map_err(|error| self.annotate(statement_id, error))?;
        self.commands.stmt_fetch_successes += 1;
        Ok(())
    }

    /// Go `clientConn.handleStmtClose`, which answers nothing.
    pub(crate) fn handle_stmt_close(&mut self, data: &[u8]) {
        self.commands.stmt_close_commands += 1;
        if let Ok(statement_id) = decode_prepared_statement_close(data) {
            drop(self.stmts.remove(statement_id, self.ctx.as_mut().expect("an open session")));
        }
    }

    /// Go `clientConn.handleStmtSendLongData`: the client reads no answer,
    /// except an error.
    pub(crate) fn handle_stmt_send_long_data(&mut self, data: &[u8]) -> Result<(), MysqlConnectionError> {
        self.commands.stmt_send_long_data_commands += 1;
        let long_data = decode_prepared_statement_send_long_data(data).map_err(|_| malformed_packet())?;
        let appended = self.stmts.append_param(
            long_data.statement_id,
            usize::from(long_data.parameter_id),
            &long_data.chunk,
            self.ctx.as_mut().expect("an open session"),
        );
        Ok(appended.map_err(|error| match error {
            AppendParamError::UnknownStatement => unknown_stmt_handler(long_data.statement_id, "stmt_send_longdata"),
            // Go `AppendParam`'s `ErrWrongArguments`.
            AppendParamError::ParameterOutOfRange => plain_mysql_error(&tidb_mysql::errors::SqlError::new(
                tidb_errno::errcode::ErrWrongArguments,
                &["stmt_send_longdata".into()],
            )),
        })?)
    }

    /// Go `clientConn.handleStmtReset`: closes the cursor and drops the long
    /// data. No statement runs, so the OK repeats the last one's answer.
    pub(crate) fn handle_stmt_reset(&mut self, data: &[u8]) -> Result<(), MysqlConnectionError> {
        self.commands.stmt_reset_commands += 1;
        // The payload is the four-byte statement ID that a close carries.
        let statement_id = decode_prepared_statement_close(data).map_err(|_| malformed_packet())?;
        if !self.stmts.reset(statement_id, self.ctx.as_mut().expect("an open session")) {
            return Err(unknown_stmt_handler(statement_id, "stmt_reset").into());
        }
        self.write_ok()
    }

    /// Go `clientConn.handleSetOption`: `CLIENT_MULTI_STATEMENTS` on (0) or
    /// off (1), answered with an EOF packet.
    pub(crate) fn handle_set_option(&mut self, data: &[u8]) -> Result<(), MysqlConnectionError> {
        match data.first_chunk().map(|option| u16::from_le_bytes(*option)) {
            Some(0) => self.capability |= ClientMultiStatements,
            Some(1) => self.capability &= !ClientMultiStatements,
            _ => return Err(malformed_packet().into()),
        }
        let capability = self.capability;
        if let Some(session) = self.ctx().migration_session() {
            session.set_client_capability(capability);
        }
        self.write_eof(self.wire_status())?;
        self.flush()
    }

    /// Go `clientConn.preparedStmt2String`: the statement's normalized text
    /// with its last arguments, as redaction allows.
    pub(crate) fn prepared_stmt_2_string(&mut self, statement_id: u32) -> String {
        let sql = self.stmts.prepared_stmt_2_string_no_args(statement_id);
        match self.ctx.as_mut().and_then(QuerySession::migration_session) {
            Some(session) => session.prepared_stmt_2_string(&sql),
            None => sql.into_owned(),
        }
    }

    /// Go `errors.Annotate(err, cc.preparedStmt2String(stmtID))`.
    fn annotate(&mut self, statement_id: u32, error: impl Into<MysqlConnectionError>) -> MysqlConnectionError {
        MysqlConnectionError::Annotated(self.prepared_stmt_2_string(statement_id), Box::new(error.into()))
    }
}

/// Go `clientConn.executeWithCursor`, up to the cursor's answer: the rows,
/// detached from the session for a lazy cursor, else read to their end.
#[inline(never)] // seldom run: kept out of its hot caller
fn execute_with_cursor(result: &mut crate::sql_node::QueryResult<'_>, lazy: bool) -> Executed {
    // Go `executeWithLazyCursor`.
    match if lazy { result.try_detach() } else { TryDetach::NotDetached } {
        TryDetach::Detached(source) => {
            let sizes = result.take_cursor_materialization().map_or(
                (
                    tidb_vardef::defaults::DEF_INIT_CHUNK_SIZE as usize,
                    tidb_vardef::defaults::DEF_MAX_CHUNK_SIZE as usize,
                ),
                |authority| (authority.init_chunk_size, authority.max_chunk_size),
            );
            return Executed::Detached(source, sizes);
        }
        // The result set is dirty.
        TryDetach::Failed(error) => return Executed::CursorFailed(error),
        TryDetach::NotDetached => {}
    }
    if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/server/avoidEagerCursorFetch").is_some() {
        return Executed::CursorFailed(MysqlError::unknown("failpoint avoids eager cursor fetch"));
    }
    match CursorState::materialize_result(result) {
        Ok(cursor) => Executed::Cursor(CursorResultSet::Eager(cursor)),
        Err(error) => Executed::CursorFailed(error),
    }
}

pub(crate) struct ConnectionPreparedStatement {
    database: String,
    /// The parsed statement is immutable after PREPARE.  Keep it behind an
    /// `Arc` so COM_STMT_EXECUTE only clones a pointer; cloning the retained
    /// AST for every execute made YCSB's point reads pay a full tree copy.
    statement: Arc<PreparedGeneral>,
    parameter_types: Option<Vec<PreparedParameterType>>,
    metrics_label: &'static str,
    /// Go `preparedQuerySQLType`, computed once at PREPARE.
    query_sql_type: crate::query_metrics::QuerySqlType,
    /// An open read-only cursor: the materialized result a cursor-mode
    /// execute stored for later `COM_STMT_FETCH` commands, with the columns
    /// it advertises and the next unread row. Go holds the same thing on the
    /// statement as a row container.
    cursor: Option<CursorResultSet>,
    /// The `COM_STMT_SEND_LONG_DATA` buffer for each parameter, indexed by
    /// parameter ID: Go's `TiDBStatement.boundParams`, allocated
    /// `make([][]byte, paramCount)` at prepare time
    /// (`pkg/server/driver_tidb.go:358`). `None` is Go's nil slice -- "this
    /// parameter was never sent as long data" -- and is what makes an empty
    /// bound buffer distinguishable from an unbound one.
    bound_params: Vec<Option<Vec<u8>>>,
    /// Number of long-data bytes currently charged to the connection's
    /// session tracker for this statement.
    bound_long_data_bytes: i64,
    /// Sticky Go `AppendParam` state: a refused chunk is reported by the next
    /// EXECUTE and further SEND_LONG_DATA chunks remain silent.
    bound_params_mem_quota_exceeded: bool,
    bound_params_too_large: bool,
}

impl ConnectionPreparedStatement {
    /// Go `CheckLongDataSize`, and what `AppendParam` could not keep: the
    /// limit may be lower now than when the data came.
    fn check_long_data_size<S: QuerySession>(&self, session: &S) -> Option<MysqlError> {
        if self.bound_params_mem_quota_exceeded {
            return Some(tidb_sqlkiller::memory_exceed_for_query(session.connection_id()).into());
        }
        let too_large = self.bound_params_too_large
            || self.bound_params.iter().any(Option::is_some) && {
                let limit = session.max_allowed_packet().unwrap_or(DEFAULT_MAX_ALLOWED_PACKET);
                self.bound_params.iter().flatten().any(|bound| bound.len() > limit)
            };
        too_large.then(|| MysqlError::from_terror(&tidb_server_err::ERR_NET_PACKET_TOO_LARGE.gen_with_stack_by_args(&[])))
    }

    /// Go `for i := range ts.boundParams { ts.boundParams[i] = nil }`.
    /// The vector keeps its prepare-time length; only the buffers go.
    fn clear_bound_params<S: QuerySession>(&mut self, session: &mut S) {
        if self.bound_long_data_bytes > 0 {
            session.release_long_data(self.bound_long_data_bytes);
            self.bound_long_data_bytes = 0;
        }
        for slot in &mut self.bound_params {
            *slot = None;
        }
        self.bound_params_mem_quota_exceeded = false;
        self.bound_params_too_large = false;
    }
}

/// Why one `COM_STMT_SEND_LONG_DATA` chunk could not be appended.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum AppendParamError {
    /// No such prepared statement handle on this connection.
    UnknownStatement,
    /// The parameter ID is at or past the statement's marker count.
    ParameterOutOfRange,
}

pub(crate) struct PreparedStatementRegistry {
    next_id: Option<u32>,
    /// Every EXECUTE looks its statement up by ID: foldhash, not SipHash.
    statements: HashMap<u32, ConnectionPreparedStatement, foldhash::fast::RandomState>,
}

impl Default for PreparedStatementRegistry {
    fn default() -> Self {
        Self {
            next_id: Some(1),
            statements: HashMap::default(),
        }
    }
}

impl PreparedStatementRegistry {
    pub(crate) fn session_states_handler<S: QuerySession>(
        &mut self,
        engine: &mut S,
        stmt: &Stmt,
    ) -> Result<(), MysqlError> {
        let effective = engine
            .migration_session()
            .and_then(|session| session.session_migration_statement(stmt).cloned());
        let stmt = effective.as_ref().unwrap_or(stmt);
        if !matches!(stmt, Stmt::Session(_) | Stmt::Admin(_)) {
            return Ok(());
        }
        self.migrate_session_states(engine, stmt)
    }

    /// [`Self::session_states_handler`] of a statement that may be `SHOW` or
    /// `SET SESSION_STATES`.
    #[inline(never)] // seldom run: kept out of its hot caller
    fn migrate_session_states<S: QuerySession>(
        &mut self,
        engine: &mut S,
        stmt: &Stmt,
    ) -> Result<(), MysqlError> {
        use tidb_session::session_states::ProtocolSessionStates;
        use tidb_sessionstates::PreparedStmtInfo;
        let is_show = matches!(stmt, Stmt::Admin(admin) if matches!(&**admin, tidb_ast::AdminStmt::Show(show) if show.tp == tidb_ast::ShowStmtType::SessionStates));
        if is_show {
            let mut state = ProtocolSessionStates::default();
            for (&id, prepared) in &self.statements {
                if prepared.bound_params.iter().any(Option::is_some) {
                    state.cannot_migrate = Some("prepared statements have bound params");
                    break;
                }
                if prepared.cursor.is_some() {
                    state.cannot_migrate = Some("prepared statements have unfetched rows");
                    break;
                }
                let sql = prepared.statement.sql();
                let types: Vec<u8> = prepared
                    .parameter_types
                    .as_ref()
                    .map(|types| {
                        types
                            .iter()
                            .flat_map(|ty| {
                                [ty.type_code(), if ty.is_unsigned() { 0x80 } else { 0 }]
                            })
                            .collect()
                    })
                    .unwrap_or_default();
                state.prepared.insert(
                    id,
                    PreparedStmtInfo {
                        name: String::new(),
                        stmt_text: sql.to_string(),
                        stmt_db: prepared.database.clone(),
                        param_types: types,
                    },
                );
            }
            if let Some(session) = engine.migration_session() {
                session.set_protocol_session_states(state);
            }
        }
        let Stmt::Session(stmt) = stmt else {
            return Ok(());
        };
        let tidb_ast::SessionStmt::SetSessionStates(set) = &**stmt else {
            return Ok(());
        };
        let state = tidb_session::session_states::parse_session_states(&set.session_states)
            .map_err(|error| {
                let error = error.to_mysql_error();
                error
            })?;
        for (id, info) in state.prepared_stmts {
            if !info.name.is_empty() {
                continue;
            }
            let types = info.param_types;
            if types.len() % 2 != 0 {
                return Err(MysqlError::unknown(
                    "invalid prepared parameter type state",
                ));
            }
            let database = info.stmt_db;
            let old_db = engine
                .migration_session()
                .map(|session| session.replace_migration_database(database.clone()));
            let result = engine.prepare_general(&info.stmt_text);
            if let Some(old_db) = old_db {
                if let Some(session) = engine.migration_session() {
                    session.replace_migration_database(old_db);
                }
            }
            let statement = result?;
            if !types.is_empty() && types.len() != statement.parameter_count() * 2 {
                return Err(MysqlError::unknown(
                    "invalid prepared parameter type count",
                ));
            }
            if let Some(mut old) = self.statements.remove(&id) {
                old.clear_bound_params(engine);
                engine.close_prepared(&old.statement);
            }
            let old_next = self.next_id;
            self.next_id = Some(id);
            let result = self.insert(statement);
            self.next_id = old_next;
            result.map_err(MysqlError::unknown)?;
            let statement = self
                .statements
                .get_mut(&id)
                .expect("inserted migration handle");
            statement.database = database;
            statement.parameter_types = (!types.is_empty()).then(|| {
                types
                    .chunks_exact(2)
                    .map(|pair| PreparedParameterType::new(pair[0], pair[1] & 0x80 != 0))
                    .collect()
            });
        }
        Ok(())
    }

    fn insert(&mut self, statement: PreparedGeneral) -> Result<u32, &'static str> {
        let statement_id = self
            .next_id
            .ok_or("prepared statement ID space exhausted")?;
        self.next_id = statement_id.checked_add(1);
        // Compute once at PREPARE; EXECUTE uses this immutable label.
        let labels = |stmt: &Stmt| (stmt.label(), crate::query_metrics::QuerySqlType::of(stmt));
        let (metrics_label, query_sql_type) = match statement.prepared_ast() {
            Some(prepared) => labels(prepared.statement()),
            None => tidb_parser::parse(statement.sql())
                .map_or(("general", crate::query_metrics::QuerySqlType::Other), |stmt| labels(&stmt)),
        };
        self.statements.insert(
            statement_id,
            ConnectionPreparedStatement {
                database: String::new(),
                bound_params: vec![None; statement.parameter_count()],
                bound_long_data_bytes: 0,
                bound_params_mem_quota_exceeded: false,
                bound_params_too_large: false,
                statement: Arc::new(statement),
                parameter_types: None,
                metrics_label,
                query_sql_type,
                cursor: None,
            },
        );
        Ok(statement_id)
    }

    fn get(&self, statement_id: u32) -> Option<&ConnectionPreparedStatement> {
        self.statements.get(&statement_id)
    }

    fn remove<S: QuerySession>(
        &mut self,
        statement_id: u32,
        session: &mut S,
    ) -> Option<ConnectionPreparedStatement> {
        let mut statement = self.statements.remove(&statement_id)?;
        session.close_prepared(&statement.statement);
        if statement.bound_long_data_bytes > 0 {
            session.release_long_data(statement.bound_long_data_bytes);
            statement.bound_long_data_bytes = 0;
        }
        Some(statement)
    }

    /// Go `clientConn.preparedStmt2StringNoArgs`.
    pub(crate) fn prepared_stmt_2_string_no_args(&self, statement_id: u32) -> std::borrow::Cow<'_, str> {
        match self.get(statement_id) {
            Some(statement) => std::borrow::Cow::Borrowed(statement.statement.sql()),
            None => format!("prepared statement not found, ID: {statement_id}").into(),
        }
    }

    /// Go `stmt.Reset` (`pkg/server/driver_tidb.go:151-160`): returns the
    /// statement, if there is one, to the state it had right after PREPARE. Go nils every
    /// `boundParams[i]`, drops the active cursor, and leaves the statement
    /// itself installed -- and `handleStmtReset` names exactly those two
    /// things it must clear, the open cursor and "the argument sent through
    /// `SEND_LONG_DATA`" (`pkg/server/conn_stmt.go:627-631`). The remembered
    /// parameter-type vector deliberately survives: Go's `TiDBStatement.Reset`
    /// leaves `paramsType` untouched, so a later execute may keep its
    /// new-parameter-bound flag clear.
    fn reset<S: QuerySession>(
        &mut self,
        statement_id: u32,
        session: &mut S,
    ) -> bool {
        let Some(statement) = self.statements.get_mut(&statement_id) else {
            return false;
        };
        statement.clear_bound_params(session);
        drop(statement.cursor.take());
        true
    }

    /// Go `TiDBStatement.AppendParam` (`pkg/server/driver_tidb.go:104-116`):
    /// appends one `COM_STMT_SEND_LONG_DATA` chunk to a parameter's buffer.
    ///
    /// A parameter ID at or past the prepared marker count is Go's
    /// `ErrWrongArguments("stmt_send_longdata")`. An empty chunk stores an
    /// empty buffer rather than nothing, which is how Go keeps "bound to the
    /// empty string" distinct from "never bound".
    fn append_param<S: QuerySession>(
        &mut self,
        statement_id: u32,
        parameter_id: usize,
        chunk: &[u8],
        session: &mut S,
    ) -> Result<(), AppendParamError> {
        let statement = self
            .statements
            .get(&statement_id)
            .ok_or(AppendParamError::UnknownStatement)?;
        let current_len = statement
            .bound_params
            .get(parameter_id)
            .ok_or(AppendParamError::ParameterOutOfRange)?
            .as_ref()
            .map_or(0, Vec::len);

        // Go treats an empty chunk as an explicit empty-string binding. It
        // runs this branch before either sticky overflow flag is consulted.
        if chunk.is_empty() {
            let statement = self
                .statements
                .get_mut(&statement_id)
                .expect("statement was present above");
            if let Some(buffer) = statement.bound_params[parameter_id].as_mut() {
                let released = i64::try_from(buffer.len()).unwrap_or(i64::MAX);
                if released > 0 {
                    session.release_long_data(released);
                    statement.bound_long_data_bytes =
                        statement.bound_long_data_bytes.saturating_sub(released);
                }
                buffer.clear();
            } else {
                statement.bound_params[parameter_id] = Some(Vec::new());
            }
            return Ok(());
        }

        if statement.bound_params_mem_quota_exceeded || statement.bound_params_too_large {
            return Ok(());
        }

        // Go bounds the accumulated value with the session's
        // `max_allowed_packet` (`vars.MaxAllowedPacket`).
        let max_allowed_packet = session.max_allowed_packet().unwrap_or(DEFAULT_MAX_ALLOWED_PACKET);
        if current_len.saturating_add(chunk.len()) > max_allowed_packet {
            self.statements
                .get_mut(&statement_id)
                .expect("statement was present above")
                .bound_params_too_large = true;
            return Ok(());
        }

        let chunk_size = i64::try_from(chunk.len()).unwrap_or(i64::MAX);
        if !session.try_consume_long_data(chunk_size) {
            self.statements
                .get_mut(&statement_id)
                .expect("statement was present above")
                .bound_params_mem_quota_exceeded = true;
            return Ok(());
        }

        let statement = self
            .statements
            .get_mut(&statement_id)
            .expect("statement was present above");
        if statement.bound_params_mem_quota_exceeded || statement.bound_params_too_large {
            // A sticky refusal must not retain bytes if a session-specific
            // implementation accepted a charge concurrently with it.
            session.release_long_data(chunk_size);
            return Ok(());
        }
        let buffer = statement.bound_params[parameter_id].get_or_insert_with(Vec::new);
        buffer.extend_from_slice(chunk);
        statement.bound_long_data_bytes =
            statement.bound_long_data_bytes.saturating_add(chunk_size);
        Ok(())
    }

    fn open_cursor(&mut self, statement_id: u32, state: CursorResultSet) -> Option<CursorResultSet> {
        self.statements
            .get_mut(&statement_id)
            .and_then(|statement| statement.cursor.replace(state))
    }

    fn take_cursor(&mut self, statement_id: u32) -> Option<CursorResultSet> {
        self.statements
            .get_mut(&statement_id)
            .and_then(|statement| statement.cursor.take())
    }
}
