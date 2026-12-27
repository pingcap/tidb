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

//! Live client-socket ownership for the bounded MySQL connection lifecycle.

use std::collections::HashMap;
use std::fmt;
use std::io::Write;
use crate::client_socket::ClientSocket;
use crate::packet_io::PacketIo;
use tidb_session::domain::peer_address::PeerAddress;
use std::sync::Arc;
use tidb_goruntime::time::Instant;

use tidb_format_textrow::result_encoder::ResultEncoder;
use crate::command::decode_command;
use crate::prepared_statement::decode_prepared_statement_close;
use crate::prepared_statement::decode_prepared_statement_fetch;
use crate::prepared_statement::decode_prepared_statement_send_long_data;
use crate::prepared_statement::encode_prepared_statement_prepare_response;
use crate::prepared_statement::split_prepared_statement_execute;
use crate::command::Command;
use tidb_protocol::CompressionAlgorithm;
use tidb_protocol::PacketError;
use tidb_protocol::PacketIoWriter;
use tidb_protocol::PacketReader;
use crate::prepared_statement::PreparedParameterType;
use crate::prepared_statement::PreparedParameterTypes;
use tidb_protocol::DEFAULT_MAX_ALLOWED_PACKET;

use crate::auth_exchange::AuthSwitchRequest;
use crate::configured_user_store::{AuthenticatedIdentity, AuthenticationFailure, ConfiguredUserStore};
use crate::connection_writers::{
    access_denied_message, account_locked_message, prepared_parameter_column,
    plain_mysql_error, write_affected_rows_ok_with_info, write_malformed_packet,
    write_eof_or_ok, write_error, write_ok, write_packet_to, write_payload, write_query_error,
    write_query_error_at, write_sql_error, write_unknown_statement, ConnectionPacketOutput, TcpResultSetSink,
    WireFraming,
};
use crate::cursor_state::{CursorFetchError, CursorResultSet, CursorState, LazyCursorState};
use tidb_session::domain::resultset_source::TryDetach;
use crate::handshake::{
    negotiate_capabilities, parse_response, parse_response_header,
    InitialHandshake, CLIENT_COMPRESS, CLIENT_CONNECT_ATTRS, CLIENT_CONNECT_WITH_DB,
    CLIENT_FOUND_ROWS, CLIENT_PLUGIN_AUTH, CLIENT_PROTOCOL_41, CLIENT_SECURE_CONNECTION,
    CLIENT_SSL, CLIENT_TRANSACTIONS, CLIENT_ZSTD_COMPRESSION_ALGORITHM, DEFAULT_COLLATION_ID,
};
use crate::mysql_tls::{ClientStream, MysqlServerTls};
use crate::native_password::new_auth_salt;
use crate::resultset_writer::{write_result_set, ResultSetSink};
use crate::secure_transport::TransportKind;
use tidb_ast::{DmlStmt, Stmt};

use crate::driver::{QuerySession, QuerySessionFactory};
use crate::sql_node::{ConnectionCancellation, ConnectionClose, ConnectionTracker, GeneralExecuteOutcome, PreparedGeneral, QueryResult, SessionContext};
use tidb_terror::MysqlError;
use tidb_variable::wire_status::{WireStatus, SERVER_STATUS_CURSOR_EXISTS, SERVER_STATUS_LAST_ROW_SEND};

/// Carries one client SQL payload's bytes for `@@character_set_client`.
///
/// Go keeps COM_QUERY bytes raw for every client charset: the scanner reads
/// them as a `string`, and only its literal conversions
/// (`Scanner.convert2Connection` for string literals, `convert2System` for
/// identifiers) consult the client encoding, refusing or replacing what it
/// cannot decode (`ErrInvalidCharacterString`, 1300). The text here carries
/// the bytes losslessly ([`tidb_hack::raw_bytes`]: valid UTF-8 as is, any
/// other byte as its escape character) and the parser applies Go's
/// conversions over the exact bytes. A `gbk`/`gb18030` client's every
/// non-ASCII byte is an escape, so the scanner's `skipRune` can step over
/// its multibyte characters by their source bytes.
fn decode_client_sql(bytes: &[u8], charset: &str) -> String {
    tidb_parser::carry_client_sql(bytes, tidb_charset::find_encoding(charset)).into_owned()
}

enum PreparedCursorOpenError {
    Query(MysqlError),
    Transport(MysqlConnectionError),
}

#[inline(never)] // seldom run: kept out of its hot caller
fn open_prepared_cursor<O: ConnectionPacketOutput + ?Sized>(
    result: &mut QueryResult<'_>,
    output: &mut O,
    framing: WireFraming,
    result_encoder: ResultEncoder,
) -> Result<CursorResultSet, PreparedCursorOpenError> {
    let cursor = CursorState::materialize_result(result).map_err(PreparedCursorOpenError::Query)?;
    let warnings = result.warning_count();
    let status = result.wire_status();
    let affected_rows = result.affected_rows();
    let last_insert_id = result.last_insert_id();
    let info = result.info().to_vec();
    let options = framing.result_set_with_output(
        status.with(SERVER_STATUS_CURSOR_EXISTS),
        warnings,
        affected_rows,
        last_insert_id,
        info,
        result_encoder,
    );
    write_execute_result_with_cursor(cursor.columns(), &options, output)?;
    Ok(CursorResultSet::Eager(cursor))
}

/// Go `executeWithLazyCursor` once `rs.TryDetach()` succeeded: wraps the
/// detached record set in the lazy cursor and answers the execute with its
/// column info, leaving every row to FETCH. `status` and `warnings` are
/// `cc.ctx.Status()` and `cc.ctx.WarningCount()` read after the detach
/// finished the statement.
#[inline(never)]
fn open_lazy_cursor<O: ConnectionPacketOutput + ?Sized>(
    source: Box<dyn tidb_session::domain::resultset_source::ResultSetSource>,
    (capacity, max_chunk_size): (usize, usize),
    status: WireStatus,
    warnings: u16,
    output: &mut O,
    framing: WireFraming,
    result_encoder: ResultEncoder,
) -> Result<CursorResultSet, PreparedCursorOpenError> {
    let cursor = LazyCursorState::wrap_with_lazy_cursor(source, capacity, max_chunk_size)
        .map_err(PreparedCursorOpenError::Query)?;
    let options = framing.result_set(
        status.with(SERVER_STATUS_CURSOR_EXISTS),
        warnings,
        result_encoder,
    );
    write_execute_result_with_cursor(cursor.columns(), &options, output)?;
    Ok(CursorResultSet::Lazy(cursor))
}

/// Go `writeExecuteResultWithCursor`, shared by the lazy and the eager
/// cursor: the column info and an EOF advertising the open cursor.
fn write_execute_result_with_cursor<O: ConnectionPacketOutput + ?Sized>(
    columns: &[tidb_server_internal_column::ColumnInfo],
    options: &crate::resultset::ResultSetOptions,
    output: &mut O,
) -> Result<(), PreparedCursorOpenError> {
    let mut sequence = 1_u8;
    crate::resultset_writer::write_column_info(
        columns,
        &options.result_encoder,
        &mut Vec::new(),
        |payload| {
            write_packet_to(output, sequence, payload)?;
            sequence = sequence.wrapping_add(1);
            Ok(())
        },
    )
    .map_err(PreparedCursorOpenError::Transport)?;
    write_eof_or_ok(output, sequence, options).map_err(PreparedCursorOpenError::Transport)
}


const CLIENT_DEPRECATE_EOF: u32 = 1 << 24;
/// `CLIENT_MULTI_STATEMENTS`: the client may send several statements in one
/// COM_QUERY. Go's server advertises it (`defaultCapability`), and
/// `handleQuery` consults the CLIENT's bit before running a split text.
const CLIENT_MULTI_STATEMENTS: u32 = 1 << 16;
/// `CLIENT_MULTI_RESULTS`: the client understands
/// `SERVER_MORE_RESULTS_EXISTS` chains. Advertised alongside
/// `CLIENT_MULTI_STATEMENTS`, as Go does.
const CLIENT_MULTI_RESULTS: u32 = 1 << 17;
/// `CLIENT_LOCAL_FILES`: client-local transfer used by LOAD STATS.
const CLIENT_LOCAL_FILES: u32 = 1 << 7;
/// Go's `defaultCapability` (`pkg/server/server.go`).
///
/// `CLIENT_CONNECT_WITH_DB` is load-bearing beyond selecting a schema. A real
/// libmysqlclient sets that bit in its *response* unconditionally, but only
/// writes the database field when the *server* advertised the bit. Omitting it
/// here therefore produced a response whose capability flags promised a field
/// the packet did not contain, so every field after the auth data -- database,
/// auth plugin, connection attributes -- was read one field early.
const SERVER_CAPABILITIES: u32 = tidb_mysql::consts::ClientLongPassword
    | tidb_mysql::consts::ClientLongFlag
    | tidb_mysql::consts::ClientInteractive
    | CLIENT_PROTOCOL_41
    | CLIENT_COMPRESS
    | CLIENT_CONNECT_WITH_DB
    | CLIENT_FOUND_ROWS
    | CLIENT_TRANSACTIONS
    | CLIENT_SECURE_CONNECTION
    | CLIENT_PLUGIN_AUTH
    | CLIENT_CONNECT_ATTRS
    | CLIENT_DEPRECATE_EOF
    | CLIENT_ZSTD_COMPRESSION_ALGORITHM
    | CLIENT_MULTI_STATEMENTS
    | CLIENT_MULTI_RESULTS
    | CLIENT_LOCAL_FILES;
const ER_ACCESS_DENIED_ERROR: u16 = 1045;
const ER_UNKNOWN_COM_ERROR: u16 = 1047;
/// SQLSTATE `08S01` for [`ER_UNKNOWN_COM_ERROR`]. Go resolves every ERR
/// packet's state through `mysql.MySQLState` (`pkg/parser/mysql/state.go`),
/// which maps `ErrUnknownCom` to `08S01`, not the `HY000` default.
const ER_UNKNOWN_COM_ERROR_STATE: [u8; 5] = *b"08S01";
/// Go's `mysql.ErrAccountHasBeenLocked` (`pkg/errno/errcode.go`): the login
/// errno an `ACCOUNT LOCK`'d (or ROLE) account gets, distinct from the
/// generic access-denied a bad password or unknown user gets.
const ER_ACCOUNT_HAS_BEEN_LOCKED: u16 = 3118;
/// Go `errno.ErrSecureTransportRequired`. It carries no SQLSTATE mapping in
/// `pkg/errno`, so it reports the default `HY000`.
const ER_SECURE_TRANSPORT_REQUIRED: u16 = 3159;
const SECURE_TRANSPORT_REQUIRED_MESSAGE: &str =
    "Connections using insecure transport are prohibited while --require_secure_transport=ON.";
/// Go's `mysql.ErUserAccessDeniedForUserAccountBlockedByPasswordLock`: the
/// errno an account auto-locked by `FAILED_LOGIN_ATTEMPTS` gets, distinct
/// again from the manual `ACCOUNT LOCK` above.
const ER_USER_ACCESS_DENIED_BLOCKED_BY_PASSWORD_LOCK: u16 = 3955;
/// Go's `mysql.ErrMustChangePasswordLogin`: the login errno an account with
/// an EXPIRED password gets when the server refuses expired logins.
const ER_MUST_CHANGE_PASSWORD_LOGIN: u16 = 1862;
pub(crate) const ER_UNKNOWN_ERROR: u16 = 1105;

/// Go `clientConn.dispatch`'s default arm (`pkg/server/conn.go:1592-1593`)
/// for a command byte with no owner. This is deliberately distinct from
/// `ER_UNKNOWN_COM_ERROR` (1047), which is Go's errno for a *known* command
/// such as `COM_FIELD_LIST` that this node has not implemented.
fn unknown_command_error(code: u8) -> MysqlError {
    plain_mysql_error(&tidb_mysql::errors::SqlError::new_f(
        ER_UNKNOWN_ERROR,
        "command %d not supported now",
        &[],
        &[code.into()],
    ))
}

/// The SQL type Go `handleQuery` counts its one statement under: EXECUTE
/// counts as the statement it runs.
fn query_sql_type<S: QuerySession>(engine: &S, stmt: &Stmt) -> crate::query_metrics::QuerySqlType {
    let stmt = match stmt {
        Stmt::Session(session) => match session.as_ref() {
            tidb_ast::SessionStmt::Execute { name, .. } => engine.prepared_stmt_by_name(name),
            _ => None,
        },
        _ => Some(stmt),
    };
    stmt.map_or(crate::query_metrics::QuerySqlType::Other, crate::query_metrics::QuerySqlType::of)
}

struct ConnectionPreparedStatement {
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

struct PreparedStatementRegistry {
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
    fn session_states_handler<S: QuerySession>(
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

    /// Go `stmt.Reset` (`pkg/server/driver_tidb.go:151-160`): returns the
    /// statement to the state it had right after PREPARE. Go nils every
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
    ) -> Result<Option<CursorResultSet>, ()> {
        match self.statements.get_mut(&statement_id) {
            Some(statement) => {
                statement.clear_bound_params(session);
                Ok(statement.cursor.take())
            }
            None => Err(()),
        }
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

/// Observable terminal state of one accepted connection.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ConnectionExit {
    /// The client sent `COM_QUIT`.
    Quit,
    /// The peer closed the socket between commands.
    PeerClosed,
    /// Authentication was rejected after an ERR packet was written.
    AuthenticationRejected,
    /// Authentication succeeded but a worker-local query session could not open.
    SessionRejected,
    /// A `KILL` / `KILL CONNECTION` ended the connection (Go closes the
    /// session's socket and the command loop stops).
    Killed,
    /// The server is shutting down and the connection held no transaction.
    ServerShutdown,
}

/// MySQL command opcodes observed while serving one connection.
///
/// Command counts advance as soon as dispatch identifies the opcode. Success
/// counts advance only after the complete success response has been written.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct ConnectionCommandCounts {
    /// Number of `COM_QUERY` commands, including rejected queries.
    pub text_query_commands: u64,
    /// Number of `COM_STMT_PREPARE` commands, including rejected prepares.
    pub stmt_prepare_commands: u64,
    /// Number of complete successful `COM_STMT_PREPARE` responses.
    pub stmt_prepare_successes: u64,
    /// Number of `COM_STMT_EXECUTE` commands, including rejected executes.
    pub stmt_execute_commands: u64,
    /// Number of complete successful `COM_STMT_EXECUTE` responses.
    pub stmt_execute_successes: u64,
    /// Number of `COM_STMT_CLOSE` commands, including malformed closes.
    pub stmt_close_commands: u64,
    /// Number of `COM_STMT_RESET` commands, including unknown handles.
    pub stmt_reset_commands: u64,
    /// Number of `COM_STMT_SEND_LONG_DATA` commands, including the ones whose
    /// handle or parameter ID was rejected. A successful one writes no packet.
    pub stmt_send_long_data_commands: u64,
    /// Number of `COM_STMT_FETCH` commands, including unknown handles.
    pub stmt_fetch_commands: u64,
    /// Number of complete successful `COM_STMT_FETCH` responses.
    pub stmt_fetch_successes: u64,
}

/// Successful lifecycle report.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ConnectionReport {
    /// Stable server connection ID advertised in the handshake.
    pub connection_id: u64,
    /// Number of successful text-query or prepared-execute commands.
    pub queries: u64,
    /// Exact command opcodes observed on this connection.
    pub commands: ConnectionCommandCounts,
    /// Why the connection stopped.
    pub exit: ConnectionExit,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct AcceptedConnectionIdentity {
    connection_id: u64,
    /// The node's identity when the connection's ID was allocated (design
    /// §6.6); `None` without a server-ID reservation, or while it is lost.
    greeting: Option<tidb_domain::server_id::Greeting>,
    peer_addr: PeerAddress,
}

/// Adds Go `clientConn.user`/`peerHost` error accounting to the ordinary
/// authenticated command writer without changing packet framing.
struct ClientErrorRecordingOutput<O> {
    inner: O,
    user: String,
    host: String,
    /// The keyspace the connection was routed to; empty before that and on a
    /// server of one keyspace.
    keyspace: String,
}

impl<O> ClientErrorRecordingOutput<O> {
    fn new(inner: O, user: String, host: String) -> Self {
        Self { inner, user, host, keyspace: String::new() }
    }

    fn set_user(&mut self, user: String) {
        self.user = user;
    }
}

impl<O: Write> Write for ClientErrorRecordingOutput<O> {
    fn write(&mut self, buffer: &[u8]) -> std::io::Result<usize> {
        self.inner.write(buffer)
    }

    // The packet writer hands every frame down as one vectored write of
    // header plus payload. Without this forwarding the default
    // `write_vectored` writes only the first slice, so each response left as
    // two TLS records and two syscalls; Go's `PacketIO` flushes a response as
    // one write.
    fn write_vectored(&mut self, buffers: &[std::io::IoSlice<'_>]) -> std::io::Result<usize> {
        self.inner.write_vectored(buffers)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.inner.flush()
    }
}

impl<O> crate::connection_writers::ClientErrorRecorder for ClientErrorRecordingOutput<O> {
    fn record_client_error(&self, code: u16) {
        tidb_errno::infoschema::increment_error_in(&self.keyspace, code, &self.user, &self.host);
    }

    fn record_client_warning(&self, code: u16) {
        tidb_errno::infoschema::increment_warning_in(&self.keyspace, code, &self.user, &self.host);
    }
}

impl<O: ConnectionPacketOutput> ConnectionPacketOutput for ClientErrorRecordingOutput<O> {
    fn write_packet(&mut self, sequence: u8, payload: &[u8]) -> Result<u8, MysqlConnectionError> {
        self.inner.write_packet(sequence, payload)
    }

    fn record_client_error(&self, code: u16) {
        crate::connection_writers::ClientErrorRecorder::record_client_error(self, code);
    }

    fn record_client_warning(&self, code: u16) {
        crate::connection_writers::ClientErrorRecorder::record_client_warning(self, code);
    }

    fn compressed_sequence(&self) -> Option<u8> {
        self.inner.compressed_sequence()
    }

    fn set_compressed_sequence(&mut self, sequence: u8) {
        self.inner.set_compressed_sequence(sequence);
    }
}

/// Records a failed text-protocol write in the statement's warning buffer:
/// go `driver_tidb.go:376` appends every error to StmtCtx. The DML
/// column-validation path already appends its own warnings, so those codes are
/// not appended twice (go's INSERT 1264 shows ONE row); a DDL error always is.

/// Go `runStmtWithRetry`'s answer to a failed attempt
/// (`conn_stmt_retry.go`, 23184f3f3f6).
enum StmtRetry {
    /// `StmtActionRetryReady`: re-run with `RetryInfo.Retrying` set.
    Retry,
    /// A TiFlash server timeout under `tidb_allow_fallback_to_tikv`: re-run
    /// without TiFlash, the timeout reported as a warning.
    TiFlashFallback(MysqlError),
    /// The error the client sees.
    Answer(MysqlError),
}

/// Go `runStmtWithRetry` after an attempt failed with `error`. Only the
/// first attempt is classified; the transaction classifies it even when
/// `safe` (Go `stmtRetrySafe`) is false because output or a file transfer
/// already happened, and a classification error replaces the statement's.
fn stmt_retry_after_error<S: QuerySession + ?Sized>(
    engine: &mut S,
    error: MysqlError,
    safe: bool,
    retried: bool,
) -> StmtRetry {
    if retried {
        return StmtRetry::Answer(error);
    }
    let retry_ready = match engine.retry_after_query_error(&error) {
        Ok(retry_ready) => retry_ready,
        Err(txn_error) => return StmtRetry::Answer(txn_error),
    };
    if !safe {
        StmtRetry::Answer(error)
    } else if retry_ready {
        StmtRetry::Retry
    } else if engine.tiflash_fallback_allowed(error.code) {
        StmtRetry::TiFlashFallback(error)
    } else {
        StmtRetry::Answer(error)
    }
}

/// Go `retryInfo.Retrying = true` with its deferred restore: `was` keeps the
/// value [`end_stmt_retry`] puts back.
fn begin_stmt_retry<S: QuerySession + ?Sized>(engine: &mut S, was: &mut Option<bool>) {
    was.get_or_insert(engine.retrying());
    engine.set_retrying(true);
}

/// Go `defer func() { retryInfo.Retrying = wasRetrying }()`, plus the
/// TiFlash engines' restore.
fn end_stmt_retry<S: QuerySession + ?Sized>(engine: &mut S, was: &mut Option<bool>) {
    if let Some(was) = was.take() {
        engine.set_retrying(was);
    }
    engine.set_tiflash_fallback(false);
}

fn record_client_warnings<O: ConnectionPacketOutput + ?Sized, S: QuerySession>(
    output: &O,
    session: &S,
) {
    WARNINGS_RECORDED.with(|recorded| recorded.set(true));
    for code in session.warning_codes() {
        output.record_client_warning(code);
    }
}

tidb_goruntime::goroutine_local! {
    /// Whether this command's response already counted its warnings. Go
    /// counts them in `clientConn.flush`, which ends every response; a
    /// response path that does not count them itself is counted once when
    /// the command ends. Goroutine-local: the response's flush may suspend.
    static WARNINGS_RECORDED: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Go Server.concurrentLimiter: one token channel shared by all connections
/// to this server. Connection count, authentication and idle sockets do not
/// consume these permits.
pub(crate) struct CommandLimiter {
    available: tidb_goruntime::chan::Receiver<()>,
    returned: tidb_goruntime::chan::Sender<()>,
}

impl CommandLimiter {
    pub(crate) fn new(limit: usize) -> Self {
        // A goroutine waiting for a token suspends (Go's channel): the
        // command holding one may run on the same worker.
        let (returned, available) = tidb_goruntime::chan::bounded(limit);
        for _ in 0..limit {
            returned.send(()).expect("new token channel is connected");
        }
        Self {
            available,
            returned,
        }
    }

    fn acquire(&self) -> CommandToken<'_> {
        let started = Instant::now();
        self.available.recv().expect("server owns the token sender");
        tidb_metrics::server::TOKENS.inc();
        // Go records integer microseconds on acquisition, not command runtime
        // (despite the histogram's `_seconds` name).
        tidb_metrics::server::GET_TOKEN_DURATION_SECONDS
            .observe(started.elapsed().as_micros() as f64);
        CommandToken { limiter: self }
    }
}

/// The borrow keeps the channel owner alive through response streaming and
/// returns exactly one token on normal completion, error or panic recovery.
struct CommandToken<'a> {
    limiter: &'a CommandLimiter,
}

impl Drop for CommandToken<'_> {
    fn drop(&mut self) {
        self.limiter
            .returned
            .send(())
            .expect("server owns the token receiver");
        tidb_metrics::server::TOKENS.dec();
    }
}

#[cfg(test)]
mod command_token_tests {
    use super::*;

    static METRICS: tidb_goruntime::sync::Mutex<()> = tidb_goruntime::sync::Mutex::new(());

    #[test]
    fn command_token_wait_is_observed_on_acquisition() {
        let _metrics = METRICS.lock().unwrap();
        let before = tidb_metrics::server::GET_TOKEN_DURATION_SECONDS.get_sample_count();
        let limiter = CommandLimiter::new(1);
        let token = limiter.acquire();
        let acquired = tidb_metrics::server::GET_TOKEN_DURATION_SECONDS.get_sample_count();
        drop(token);
        assert_eq!(
            acquired,
            before + 1,
            "Go records token wait before executing the command"
        );
        assert_eq!(
            tidb_metrics::server::GET_TOKEN_DURATION_SECONDS.get_sample_count(),
            acquired,
            "release must not record command execution time as token wait"
        );
    }

    #[test]
    fn command_token_returns_on_unwind_and_zero_has_no_permits() {
        let _metrics = METRICS.lock().unwrap();
        let limiter = CommandLimiter::new(2);
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _first = limiter.acquire();
            let _second = limiter.acquire();
            assert!(limiter.available.is_empty());
            panic!("command failed");
        }));
        assert!(result.is_err());
        assert_eq!(limiter.available.len(), 2);
        // Go normalizes zero only while loading a config file. An explicit
        // zero CLI override produces an empty token channel, not unlimited.
        assert!(CommandLimiter::new(0).available.is_empty());
    }
}

/// Fatal socket/protocol failure that prevents orderly command continuation.
#[derive(Debug)]
pub enum MysqlConnectionError {
    /// Cloning or configuring the accepted TCP stream failed.
    Io(std::io::Error),
    /// MySQL packet framing failed.
    Packet(PacketError),
    /// The checked handshake encoder or parser rejected the peer.
    Handshake(String),
    /// A result failed after response bytes may already have escaped.
    PartialResult(String),
    /// The statement was published and then lost its answer, so whether it
    /// committed is unknown and this connection must end without a verdict.
    ///
    /// Go `pkg/server/conn.go:1288-1291`:
    ///
    /// > } else if terror.ErrResultUndetermined.Equal(err) {
    /// >     logutil.Logger(ctx).Warn("result undetermined, close this connection", zap.Error(err))
    /// >     server_metrics.DisconnectErrorUndetermined.Inc()
    /// >     return
    ///
    /// It `return`s from the command loop *without* writing an ERR packet: no
    /// SQL error code can express "unknown", and a client that receives an
    /// error is entitled to retry — which double-applies if the commit landed.
    /// A closed connection is the one answer the client cannot mistake for a
    /// verdict.
    ResultUndetermined(String),
    /// The connection's command loop panicked and was recovered.
    ///
    /// Go `pkg/server/conn.go` `Run`'s deferred `recover()`: a panicking
    /// statement logs "connection running loop panic" and closes ITS
    /// connection while the server keeps serving. Command recovery attempts
    /// ERR 1105 through the retained packet writer before cleanup, preserving
    /// its sequence, compression and buffered response bytes.
    Panicked(String),
}

impl fmt::Display for MysqlConnectionError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(error) => write!(formatter, "TCP I/O failed: {error}"),
            Self::Packet(error) => write!(formatter, "MySQL packet failed: {error}"),
            Self::Handshake(message) => formatter.write_str(message),
            Self::PartialResult(message) => {
                write!(formatter, "result failed after bytes escaped: {message}")
            }
            Self::ResultUndetermined(message) => {
                write!(
                    formatter,
                    "result undetermined, close this connection: {message}"
                )
            }
            Self::Panicked(message) => {
                write!(formatter, "connection running loop panic: {message}")
            }
        }
    }
}

impl std::error::Error for MysqlConnectionError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io(error) => Some(error),
            Self::Packet(error) => Some(error),
            Self::Handshake(_)
            | Self::PartialResult(_)
            | Self::ResultUndetermined(_)
            | Self::Panicked(_) => None,
        }
    }
}

impl From<PacketError> for MysqlConnectionError {
    fn from(error: PacketError) -> Self {
        Self::Packet(error)
    }
}

/// Go's `authSha` packet: the one-byte command that introduces a
/// caching_sha2 / sm3 authentication decision, and the `fastAuthFail`
/// decision itself. TiDB caches nothing and serves no RSA public key, so
/// `fastAuthFail` is the ONLY decision it ever sends
/// (`server/conn.go`'s "Currently we always send a FastAuthFail").
const SHA2_FAST_AUTH_COMMAND: u8 = 1;
const SHA2_FAST_AUTH_FAIL: u8 = 4;

/// Serves one accepted socket on a MySQL port that offers no TLS.
///
/// The port advertises no `CLIENT_SSL`, so a client that wants TLS is refused
/// by the negotiation rather than left waiting for an upgrade.
pub fn serve_mysql_connection<F: QuerySessionFactory>(
    stream: impl Into<ClientSocket>,
    peer_addr: impl Into<PeerAddress>,
    cancellation: ConnectionCancellation,
    factory: &F,
    users: &ConfiguredUserStore,
    tracker: &Arc<ConnectionTracker>,
    max_allowed_packet: usize,
) -> Result<ConnectionReport, MysqlConnectionError> {
    serve_mysql_connection_with_tls(
        stream,
        peer_addr,
        cancellation,
        factory,
        users,
        tracker,
        max_allowed_packet,
        None,
    )
}

/// Serves one accepted socket through handshake, optional TLS upgrade,
/// authentication, commands, result/error writes, and exactly-once connection
/// cleanup.
///
/// `tls` is both the advertisement and the capability: `CLIENT_SSL` reaches the
/// initial handshake packet exactly when material is present, matching Go's
/// `s.capability |= mysql.ClientSSL` guard in `pkg/server/server.go`.
#[allow(clippy::too_many_arguments)]
pub fn serve_mysql_connection_with_tls<F: QuerySessionFactory>(
    stream: impl Into<ClientSocket>,
    peer_addr: impl Into<PeerAddress>,
    cancellation: ConnectionCancellation,
    factory: &F,
    users: &ConfiguredUserStore,
    tracker: &Arc<ConnectionTracker>,
    max_allowed_packet: usize,
    tls: Option<&MysqlServerTls>,
) -> Result<ConnectionReport, MysqlConnectionError> {
    serve_mysql_connection_with_runtime(
        stream.into(),
        peer_addr.into(),
        cancellation,
        factory,
        users,
        None,
        tracker,
        MysqlConnectionRuntime {
            max_allowed_packet,
            tls,
            server_port: None,
            proxy_protocol: None,
            client_registration: None,
        },
    )
}

/// Go `clientConn.handleHandshakeError`: a refused or broken handshake, whose
/// error is in `events`.
fn handle_handshake_error(
    events: &ConnectionExtensions,
    result: &Result<ConnectionReport, MysqlConnectionError>,
    connection_id: u64,
    peer_addr: PeerAddress,
) {
    use tidb_log::{Field, Value};
    let logger = tidb_logutil::with_conn_id(&tidb_logutil::bg_logger(), connection_id);
    let remote_addr = Field::new("remote addr", Value::Str(peer_addr.remote_addr()));
    if matches!(result, Err(MysqlConnectionError::Packet(PacketError::EndOfStream))) {
        logger.debug("EOF", &[remote_addr]);
    } else if events.refusal != tidb_errno::errcode::ErrConCount {
        tidb_metrics::server::HANDSHAKE_ERROR_TOTAL.inc();
        let error = events.info.error.clone().unwrap_or_default();
        logger.warn("Server.onConn handshake", &[Field::new("error", Value::Str(error)), remote_addr]);
    }
}

/// What Go `clientConn.Run` logs and counts as it returns: `handleDispatchError`
/// for a COM_QUIT and an undetermined result, `handleRunPanic`, and
/// `handleReadCommandError` for a client that is gone, idle for too long or
/// killed while it was idle. A connection that ends between two commands, for a
/// kill or the server's shutdown, counts nowhere.
fn handle_run_end(
    events: &ConnectionExtensions,
    result: &Result<ConnectionReport, MysqlConnectionError>,
    connection_id: u64,
) {
    use crate::server_metrics::disconnect;
    use std::io::ErrorKind;
    let logger = tidb_logutil::with_conn_id(&tidb_logutil::bg_logger(), connection_id);
    let kind = match result {
        Ok(report) => match (report.exit, &events.reading) {
            (ConnectionExit::Quit, _) => disconnect::NORMAL,
            (ConnectionExit::PeerClosed, _) => disconnect::BY_CLIENT_WITH_ERROR,
            (ConnectionExit::Killed, Some(_)) => {
                logger.info("read packet timeout because of killed connection", &[]);
                disconnect::BY_CLIENT_WITH_ERROR
            }
            _ => return,
        },
        Err(MysqlConnectionError::ResultUndetermined(message)) => {
            logger.warn("result undetermined, close this connection", &[crate::zap_error(message)]);
            disconnect::UNDETERMINED
        }
        Err(MysqlConnectionError::Panicked(_)) => return,
        Err(error) => {
            match (error, events.reading) {
                (MysqlConnectionError::Packet(PacketError::Io(io)), Some((start, wait_timeout)))
                    if matches!(io.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut) =>
                {
                    logger.info(
                        "read packet timeout, close this connection",
                        &[
                            tidb_log::Field::duration("idle", start.elapsed()),
                            tidb_log::Field::new("waitTimeout", tidb_log::Value::U64(wait_timeout.as_secs())),
                            crate::zap_error(io),
                        ],
                    );
                }
                // The client has its answer; it is no noticeable error.
                (MysqlConnectionError::Packet(PacketError::PacketTooLarge { .. }), Some(_))
                | (MysqlConnectionError::Packet(PacketError::EndOfStream) | MysqlConnectionError::PartialResult(_), _) => {}
                _ => logger.warn("read packet failed, close this connection", &[crate::zap_error(error)]),
            }
            disconnect::BY_CLIENT_WITH_ERROR
        }
    };
    tidb_metrics::server::DISCONNECTION_TOTAL.with_label_values(&[kind]).inc();
}

pub(crate) struct MysqlConnectionRuntime<'a> {
    pub(crate) server_port: Option<u16>,
    pub(crate) max_allowed_packet: usize,
    pub(crate) tls: Option<&'a MysqlServerTls>,
    /// The connection's peer may send a PROXY protocol header.
    pub(crate) proxy_protocol: Option<&'a crate::proxy_protocol::ProxyProtocolListener>,
    /// The connection's entry in the server's drained and killed clients
    /// (Go `s.clients`), which the connection leaves as it closes.
    pub(crate) client_registration: Option<crate::sql_node::ActiveSocketRegistration>,
}

/// What Go `checkAuthPlugin` does with the connection after reading the
/// account's plugin.
enum AuthPluginDecision {
    /// Keep the response the client sent.
    Keep,
    /// Send an auth switch to this server-side plugin and use its answer.
    Switch(String),
    /// `auth_socket`: the response is the peer process's OS user.
    SocketUser,
}

/// Go `checkAuthPlugin`'s refusals.
#[derive(Debug)]
enum AuthPluginRefusal {
    /// `ErrAccessDenied`: no account matches, or `auth_socket` off a Unix
    /// socket.
    AccessDenied,
    /// `ErrNotSupportedAuthMode`: a client without plugin support for an
    /// account on another plugin.
    NotSupportedAuthMode,
    /// `servererr.ErrUserPrefixMismatch`: in Starter mode, a prefixed name
    /// whose prefix is not the assigned keyspace's.
    UserPrefixMismatch,
}

/// Go `clientConn.checkUserVariantMismatch` (`server/conn.go:898`): a name
/// that already carries some `prefix.` but fails the policy names another
/// keyspace's account.
fn check_user_variant_mismatch(
    policy: &tidb_keyspace::UsernamePolicy,
    user: &str,
) -> Result<(), AuthPluginRefusal> {
    if policy.validate_username(user).is_err() && policy.validate_username_format(user) {
        tidb_log::warn(
            "username variants mismatch",
            &[
                tidb_log::Field::new("user", tidb_log::Value::Str(user.to_owned())),
                // Go `keyspace.GetKeyspaceNameBySettings()`: the keyspace
                // whose prefix the policy requires.
                tidb_log::Field::new("assigned-keyspace", tidb_log::Value::Str(policy_prefix(policy))),
            ],
        );
        return Err(AuthPluginRefusal::UserPrefixMismatch);
    }
    Ok(())
}

/// The keyspace prefix `policy` requires; empty for the default policy.
fn policy_prefix(policy: &tidb_keyspace::UsernamePolicy) -> String {
    match policy {
        tidb_keyspace::UsernamePolicy::Prefix { user_prefix } => user_prefix.clone(),
        tidb_keyspace::UsernamePolicy::Default => String::new(),
    }
}

/// Go `clientConn.matchIdentityWithVariants` (`server/conn.go:910`): the
/// account plugin of the first policy variant of `user` that matches an
/// account, rewriting `user` to that variant as Go sets `cc.user`.
/// `Ok(None)` is Go's `ErrIdentityNotFound`, which `checkAuthPlugin` answers
/// with the exact-name lookup. `policy` is Go's `keyspace.GetUsernamePolicy()`
/// for the connection's keyspace, passed in by the caller.
fn match_identity_with_variants(
    policy: &tidb_keyspace::UsernamePolicy,
    users: &ConfiguredUserStore,
    user: &mut String,
    host: &str,
) -> Result<Option<String>, AuthPluginRefusal> {
    for variant in policy.get_username_variants(user) {
        let Some(plugin) = users.match_identity(&variant, host) else {
            continue;
        };
        tidb_log::info(
            "found user identity with variants",
            &[
                tidb_log::Field::new("user", tidb_log::Value::Str(user.clone())),
                tidb_log::Field::new("matched-user", tidb_log::Value::Str(variant.clone())),
                tidb_log::Field::new("host", tidb_log::Value::Str(host.to_owned())),
            ],
        );
        *user = variant;
        return Ok(Some(plugin));
    }
    check_user_variant_mismatch(policy, user)?;
    Ok(None)
}

/// Go `clientConn.checkAuthPlugin` (`server/conn.go:939`): `server_plugin` is
/// `cc.authPlugin`, `client_plugin` is `resp.AuthPlugin`, which a switch
/// rewrites, and `user` is `cc.user`, which a Starter username variant
/// rewrites. `keyspace` is the keyspace the connection was routed to, whose
/// username policy resolves the variants.
fn check_auth_plugin(
    server_plugin: &str,
    client_plugin: &mut String,
    plugin_auth: bool,
    keyspace: &tidb_keyspace::KeyspaceContext,
    users: &ConfiguredUserStore,
    user: &mut String,
    peer: &PeerAddress,
) -> Result<AuthPluginDecision, AuthPluginRefusal> {
    // Go resolves variants in Starter deployments. A multi-keyspace node
    // keys every tenant's accounts by its keyspace prefix the same way
    // (design §4.1), so a plain name routed to a keyspace logs in as that
    // keyspace's prefixed account there too.
    if tidb_keyspace::is_multi_keyspace_mode() {
        // A prefix names its keyspace, even if this one has an account whose
        // own name starts like it (design §4).
        if tidb_keyspace::keyspace_of_user(user).is_some_and(|named| named != keyspace.name()) {
            return Err(AuthPluginRefusal::UserPrefixMismatch);
        }
        // A session token names an account and a host but no keyspace, so
        // another keyspace's account of the same name could use it. Tokens
        // stay off until they carry the keyspace (design phase 3g).
        if client_plugin == tidb_mysql::consts::AuthTiDBSessionToken {
            return Err(AuthPluginRefusal::AccessDenied);
        }
    }
    let variants = (tidb_config_deploymode::is_starter() || tidb_keyspace::is_multi_keyspace_mode())
        .then(|| keyspace.username_policy());
    check_auth_plugin_resolving(server_plugin, client_plugin, plugin_auth, variants.as_ref(), users, user, peer)
}

/// [`check_auth_plugin`] resolving login names through `variants`, the
/// routed keyspace's username policy, when the node resolves them at all.
fn check_auth_plugin_resolving(
    server_plugin: &str,
    client_plugin: &mut String,
    plugin_auth: bool,
    variants: Option<&tidb_keyspace::UsernamePolicy>,
    users: &ConfiguredUserStore,
    user: &mut String,
    peer: &PeerAddress,
) -> Result<AuthPluginDecision, AuthPluginRefusal> {
    use tidb_mysql::consts::{
        AuthMySQLClearPassword, AuthNativePassword, AuthSocket, AuthTiDBAuthToken,
        AuthTiDBSessionToken,
    };
    // `tidb_session_token` is always permitted and skips the stored plugin.
    if client_plugin == AuthTiDBSessionToken {
        return Ok(AuthPluginDecision::Keep);
    }
    // Find the identity of the user based on username and peer host.
    let host = peer.host();
    let mut identity = None;
    if let Some(policy) = variants {
        identity = match_identity_with_variants(
            policy,
            users,
            user,
            &host,
        )?;
    }
    let mut user_plugin = match identity {
        Some(user_plugin) => user_plugin,
        None => users
            .match_identity(user, &host)
            .ok_or(AuthPluginRefusal::AccessDenied)?,
    };
    if let Some(value) = tidb_failpoint::eval("github.com/pingcap/tidb/pkg/server/FakeUser") {
        user_plugin = value.string();
    }
    if user_plugin == AuthSocket {
        if !peer.is_unix_socket() {
            return Err(AuthPluginRefusal::AccessDenied);
        }
        AuthSocket.clone_into(client_plugin);
        return Ok(AuthPluginDecision::SocketUser);
    }
    if user_plugin.is_empty() {
        // No user plugin set, assuming MySQL Native Password.
        if client_plugin != AuthNativePassword && plugin_auth {
            AuthNativePassword.clone_into(client_plugin);
            return Ok(AuthPluginDecision::Switch(AuthNativePassword.to_owned()));
        }
        return Ok(AuthPluginDecision::Keep);
    }
    if server_plugin != user_plugin || server_plugin != client_plugin.as_str() {
        let user_plugin = if user_plugin == AuthTiDBAuthToken {
            AuthMySQLClearPassword.to_owned()
        } else {
            user_plugin
        };
        if plugin_auth {
            client_plugin.clone_from(&user_plugin);
            return Ok(AuthPluginDecision::Switch(user_plugin));
        }
        if user_plugin != AuthNativePassword {
            // MySQL 5.1 and older don't support authentication plugins yet.
            return Err(AuthPluginRefusal::NotSupportedAuthMode);
        }
    }
    Ok(AuthPluginDecision::Keep)
}

/// Go's lazy PROXY protocol listener: the client the header names, which comes
/// with the connection's first bytes. `info` then tells of that client.
fn client_behind_proxy(
    listener: &crate::proxy_protocol::ProxyProtocolListener,
    socket: &ClientSocket,
    peer: PeerAddress,
    info: &mut tidb_variable::connection_info::ConnectionInfo,
) -> Result<PeerAddress, MysqlConnectionError> {
    let client = listener.read_client_addr_behind_proxy(socket, peer).map_err(MysqlConnectionError::Io)?;
    info.host = client.host();
    info.client_ip = client.host();
    if let PeerAddress::Tcp(address) = client {
        info.client_port = address.port().to_string();
    }
    Ok(client)
}

/// Go `readOptionalSSLRequestAndHandshakeResponse`'s use of the gateway: in
/// starter mode a client without TLS of its own may name the TLS connection a
/// gateway terminated for it.
fn gateway_tls_of(
    capability: u32,
    attrs: &std::collections::HashMap<crate::handshake_response::WireString, crate::handshake_response::WireString>,
) -> Option<tidb_variable::vars::TlsConnectionState> {
    if capability & CLIENT_SSL != 0 || !tidb_config_deploymode::is_starter() {
        return None;
    }
    let key = std::env::var("GATEWAY_SECURECONN_ATTR_KEY").ok().filter(|key| !key.is_empty())?;
    let (_, value) = attrs.iter().find(|(name, _)| name.to_string_lossy() == key)?;
    gateway_tls_state(&value.to_string_lossy())
}

/// Go `handleFieldList`: one definition packet, with its default, for each
/// column of the table `data` names up to its first NUL; the column pattern
/// after it is not read.
fn handle_field_list<S: QuerySession, O: ConnectionPacketOutput + ?Sized>(
    engine: &mut S,
    output: &mut O,
    data: &[u8],
    framing: WireFraming,
    encoder: ResultEncoder,
    protocol_41: bool,
) -> Result<(), MysqlConnectionError> {
    let table = data.split(|byte| *byte == 0).next().unwrap_or_default();
    let columns = match engine.field_list(&String::from_utf8_lossy(table)) {
        Ok(columns) => columns,
        Err(error) => return Ok(write_query_error(output, &error, protocol_41)?),
    };
    let (mut sequence, mut packet) = (1_u8, Vec::new());
    for column in &columns {
        packet.clear();
        column.dump_with_default(&mut packet, &encoder);
        sequence = output.write_packet(sequence, &packet)?;
    }
    write_eof_or_ok(output, sequence, &framing.result_set(engine.wire_status(), engine.warning_count(), encoder))?;
    Ok(())
}

/// Go's `json.Unmarshal` of the gateway's connection attribute into a
/// `tls.ConnectionState`: the TLS connection the gateway terminated, `None`
/// unless it names a version and a cipher suite.
fn gateway_tls_state(attr_value: &str) -> Option<tidb_variable::vars::TlsConnectionState> {
    #[derive(serde::Deserialize)]
    #[serde(rename_all = "PascalCase", default)]
    #[derive(Default)]
    struct State {
        version: u16,
        cipher_suite: u16,
    }
    let state: State = serde_json::from_str(attr_value).ok()?;
    (state.version != 0 && state.cipher_suite != 0).then(|| tidb_variable::vars::TlsConnectionState {
        version: state.version,
        cipher_suite: state.cipher_suite,
        peer_certificates: Vec::new(),
    })
}

/// The error of a refused login. The unknown errors, such as `Unknown auth
/// plugin` and `malform packet error`, are plain ones without a class.
fn login_error(code: u16, state: [u8; 5], message: impl Into<String>) -> MysqlError {
    let identity = (code != ER_UNKNOWN_ERROR).then(|| {
        tidb_terror::TerrorIdentity::new(tidb_terror::TerrorClass::Server, tidb_terror::TerrorCode::new(code as isize))
    });
    MysqlError::new(code, state, message).with_identity(identity)
}

/// Go `TiDBDriver.OpenCtx` runs `session.SetCollation`
/// with the handshake's collation id as soon as the session exists, before the
/// initial database: character_set_client/connection/results take the
/// collation's charset and collation_connection the collation, written
/// directly, with no statement. A pymysql client's utf8mb4 handshake therefore
/// governs connection comparisons with utf8mb4_general_ci, not this server's
/// bin default. An id Go does not know fails the connection.
fn open_session_with_collation<F: QuerySessionFactory>(
    factory: &F,
    context: SessionContext,
    collation: u8,
) -> Result<F::Session, MysqlError> {
    let mut session = factory.open_session(context)?;
    match session.set_collation(collation) {
        Ok(()) => Ok(session),
        Err(error) => {
            session.close_for_reset();
            Err(error)
        }
    }
}

/// A refusal that is a statement's or the session's error: the error packet,
/// then the connection's end as `exit`.
#[allow(clippy::too_many_arguments)]
fn refuse_connection<O: ConnectionPacketOutput + ?Sized>(
    events: &mut ConnectionExtensions,
    output: &mut O,
    sequence: u8,
    error: &MysqlError,
    protocol_41: bool,
    connection_id: u64,
    commands: ConnectionCommandCounts,
    exit: ConnectionExit,
) -> Result<ConnectionReport, MysqlConnectionError> {
    events.refuse(error);
    write_sql_error(output, sequence, error, protocol_41)?;
    Ok(ConnectionReport { connection_id, queries: 0, commands, exit })
}

/// A refused login: the error packet, then the connection's end.
fn rejected_login<O: ConnectionPacketOutput + ?Sized>(
    events: &mut ConnectionExtensions,
    output: &mut O,
    sequence: u8,
    error: &MysqlError,
    protocol_41: bool,
    connection_id: u64,
    commands: ConnectionCommandCounts,
) -> Result<ConnectionReport, MysqlConnectionError> {
    let exit = ConnectionExit::AuthenticationRejected;
    refuse_connection(events, output, sequence, error, protocol_41, connection_id, commands, exit)
}

pub(crate) fn serve_mysql_connection_with_runtime<F: QuerySessionFactory>(
    stream: ClientSocket,
    peer_addr: PeerAddress,
    cancellation: ConnectionCancellation,
    factory: &F,
    users: &ConfiguredUserStore,
    router: Option<&dyn crate::keyspace_registry::ConnectionRouter<F>>,
    tracker: &Arc<ConnectionTracker>,
    runtime: MysqlConnectionRuntime<'_>,
) -> Result<ConnectionReport, MysqlConnectionError> {
    if tracker.identity_lost() {
        tidb_logutil::bg_logger().warn("reject connection due to lost connection to PD", &[]);
        return Err(MysqlConnectionError::Io(std::io::Error::new(
            std::io::ErrorKind::ConnectionAborted,
            "lost connection to PD",
        )));
    }
    // Go registers `compressionStats` in the server package's `init`, before
    // any connection it serves.
    crate::stat::register_compression_statistics();
    let mut lease = tracker.begin();
    // Go `Server.onConn`.
    let standby_controller = crate::standby_node::server_standby_controller();
    if let Some(controller) = &standby_controller {
        controller.on_conn_active();
    }
    // Go `server.go:303` + `conn.go:435-439`: the connection gauge enters
    // under the default label and leaves under the session's last group.
    crate::query_metrics::note_connection_start();
    // Go `server.go:591`, once a connection is accepted.
    tidb_logutil::bg_logger().debug("accept new connection success", &[]);
    let shutdown = cancellation.clone();
    let mut commands = ConnectionCommandCounts::default();
    let mut events =
        ConnectionExtensions::new(&stream, peer_addr, lease.id(), runtime.server_port)?;
    events.emit(tidb_extension::ConnEventTp::Connected);
    // Keep worker containment for setup or cleanup panics. Command Run owns
    // its own recovery while the live session and framed writer still exist.
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        serve_connection_inner(
            stream,
            AcceptedConnectionIdentity {
                connection_id: lease.id(),
                greeting: lease.greeting(),
                peer_addr,
            },
            cancellation,
            factory,
            users,
            router,
            runtime,
            &mut commands,
            &tracker.command_limiter,
            &tracker.user_resource,
            &tracker.clients,
            &mut events,
        )
    }))
    .unwrap_or_else(|payload| {
        Err(MysqlConnectionError::Panicked(connection_panic_message(
            payload,
            lease.id(),
        )))
    });
    if matches!(result, Err(MysqlConnectionError::Panicked(_))) {
        tidb_metrics::server::PANIC_TOTAL.with_label_values(&["session"]).inc();
    }
    if !events.handshaken {
        if events.info.error.is_none() {
            events.info.error = Some(result.as_ref().err().map_or_else(
                || "Could not open session".to_owned(),
                |error| error.to_string(),
            ));
        }
        events.emit(tidb_extension::ConnEventTp::HandshakeRejected);
        handle_handshake_error(&events, &result, lease.id(), peer_addr);
    } else if events.accepted {
        handle_run_end(&events, &result, lease.id());
    }
    events.info.error = None;
    events.emit(tidb_extension::ConnEventTp::Disconnected);
    let failed = result.is_err() && !shutdown.is_cancelled();
    if failed {
        lease.mark_failed();
    }
    let connection_id = lease.id();
    drop(lease);
    crate::query_metrics::note_connection_end();
    // Go `onConn`'s `logutil.Logger(ctx).Debug("connection closed")`, deferred
    // once the handshake is done.
    if events.handshaken {
        tidb_logutil::with_conn_id(&tidb_logutil::bg_logger(), connection_id)
            .debug("connection closed", &[]);
    }
    result
}

/// Reads one handshake response. Go `readOptionalSSLRequestAndHandshakeResponse`
/// answers a packet whose sequence is not `sequence` before the connection
/// ends; only a client past its SSLRequest has negotiated the SQL state.
fn read_handshake_response<R: std::io::Read, O: ConnectionPacketOutput + ?Sized>(
    reader: &mut PacketReader<R>,
    output: &mut O,
    socket: &ClientSocket,
    sequence: u8,
) -> Result<Vec<u8>, MysqlConnectionError> {
    let error = match crate::packet_io::count_read(reader.read_packet()) {
        Ok(payload) => return Ok(payload),
        Err(error) => error,
    };
    if let PacketError::InvalidSequence { expected, received } = &error {
        write_error(
            output,
            sequence,
            tidb_errno::errcode::ErrInvalidSequence,
            *b"HY000",
            format!("invalid sequence, received {received} while expecting {expected}"),
            sequence > 1,
        )?;
        // Go's buffered reader already took what the client sent: closing a
        // socket with unread bytes resets it, which can drop the answer.
        let _ = socket.recv_nonblocking(&mut [0; 16 << 10]);
    }
    Err(error.into())
}

#[allow(clippy::too_many_arguments)]
#[allow(clippy::too_many_arguments)]
fn serve_connection_inner<F: QuerySessionFactory>(
    stream: ClientSocket,
    identity: AcceptedConnectionIdentity,
    cancellation: ConnectionCancellation,
    factory: &F,
    users: &ConfiguredUserStore,
    router: Option<&dyn crate::keyspace_registry::ConnectionRouter<F>>,
    mut runtime: MysqlConnectionRuntime<'_>,
    commands: &mut ConnectionCommandCounts,
    command_limiter: &CommandLimiter,
    user_resource: &crate::user_connections::UserResource,
    clients: &crate::sql_node::ServerClients,
    events: &mut ConnectionExtensions,
) -> Result<ConnectionReport, MysqlConnectionError> {
    let AcceptedConnectionIdentity {
        connection_id,
        greeting,
        peer_addr,
    } = identity;
    // The KILL path shuts the raw socket down from another thread, so it keeps
    // its own descriptor: a TLS session cannot be cloned, and shutting the
    // descriptor down is what wakes a blocked read either way.
    let stream_for_close = stream.try_clone().map_err(MysqlConnectionError::Io)?;
    // A second raw clone feeds the statement watchdog's client-EOF peek (the
    // original clone moves into `ConnectionClose` below).
    let stream_for_watch = stream_for_close
        .try_clone()
        .map_err(MysqlConnectionError::Io)?;
    // Reader and writer share one connection object, because after a TLS
    // upgrade there is exactly one TLS session and both directions run through
    // it.
    let socket = ClientStream::plain(stream);
    let mut output =
        ClientErrorRecordingOutput::new(socket.clone(), String::new(), peer_addr.host());
    let server_capabilities = if runtime.tls.is_some() {
        SERVER_CAPABILITIES | CLIENT_SSL
    } else {
        SERVER_CAPABILITIES
    };
    let salt = new_auth_salt();
    // Go `writeInitialHandshake`: the server advertises
    // `@@global.default_authentication_plugin` (`cc.authPlugin`).
    let server_plugin = users.default_authentication_plugin();
    let handshake = InitialHandshake {
        // Go `dump.Uint32(data, uint32(cc.connectionID))`.
        connection_id: connection_id as u32,
        salt: salt.to_vec(),
        capability: server_capabilities,
        collation: DEFAULT_COLLATION_ID,
        // Go `writeInitialHandshake` (`pkg/server/conn.go:496`) hardcodes this
        // one word, and only this one: the handshake precedes any session.
        status_flags: WireStatus::AUTOCOMMIT.bits(),
        server_version: tidb_mysql::runtime_versions().server_version,
        auth_plugin: server_plugin.clone(),
    };
    let packet = handshake
        .encode_packet()
        .map_err(|error| MysqlConnectionError::Handshake(error.to_string()))?;
    let logger = tidb_logutil::with_conn_id(&tidb_logutil::bg_logger(), connection_id);
    output.write_all(&packet).and_then(|()| output.flush()).map_err(|error| {
        logger.debug("Write init handshake to client fail", &[crate::zap_error(&error)]);
        MysqlConnectionError::Io(error)
    })?;
    crate::packet_io::count_written(packet.len());

    let peer_addr = match runtime.proxy_protocol {
        None => peer_addr,
        Some(listener) => {
            let client = client_behind_proxy(listener, &stream_for_watch, peer_addr, &mut events.info.connection_info)?;
            output.host = client.host();
            client
        }
    };
    let mut reader =
        PacketReader::with_max_allowed_packet(socket.clone(), runtime.max_allowed_packet);
    reader.set_sequence(1);
    let mut auth_payload = read_handshake_response(&mut reader, &mut output, &stream_for_watch, 1).inspect_err(|error| {
        if matches!(error, MysqlConnectionError::Packet(PacketError::EndOfStream)) {
            logger.debug("wait handshake response fail due to connection has be closed by client-side", &[]);
        } else {
            logger.debug("wait handshake response fail", &[crate::zap_error(error)]);
        }
    })?;
    // Go rejects a pre-4.1 client from the two-byte capability prefix before
    // attempting to parse Response41. Keeping this boundary ahead of TLS and
    // body parsing also preserves the source error when the remaining bytes
    // are not a valid Response41 packet.
    if auth_payload.len() >= 2 {
        let capability = u16::from_le_bytes([auth_payload[0], auth_payload[1]]);
        if u32::from(capability) & CLIENT_PROTOCOL_41 == 0 {
            logger.warn("ClientProtocol41 flag is not set, please upgrade client", &[]);
            return rejected_login(
                events,
                &mut output,
                2,
                &login_error(tidb_mysql::errors::errcode::ErrNotSupportedAuthMode, *b"08004", tidb_mysql::errors::errname::ErrNotSupportedAuthMode.raw),
                false,
                connection_id,
                *commands,
            );
        }
    } else {
        let data = tidb_log::Value::Str(String::from_utf8_lossy(&auth_payload).into_owned());
        logger.warn("got malformed handshake response", &[tidb_log::Field::new("packetData", data)]);
    }
    // Go's `clientConn.handshake`: the common header is parsed first, and a
    // response that set CLIENT_SSL while the server holds a TLS config is a
    // *truncated* SSLRequest -- the socket is upgraded and the client repeats a
    // full HandshakeResponse41 over the encrypted stream, so this connection
    // reads two response packets. Sequence numbering is continuous across the
    // upgrade, which is why every later reply sequence shifts by one.
    let mut reply_sequence = 2_u8;
    if let Some(tls) = runtime.tls {
        let wants_tls = parse_response_header(&auth_payload)
            .is_ok_and(|(header, _)| header.capability & CLIENT_SSL != 0);
        if wants_tls {
            socket
                .upgrade_to_tls(tls)
                .map_err(MysqlConnectionError::Io)?;
            auth_payload = read_handshake_response(&mut reader, &mut output, &stream_for_watch, 2).inspect_err(|error| {
                logger.warn("read handshake response failure after upgrade to TLS", &[crate::zap_error(error)]);
            })?;
            reply_sequence = 3;
        }
    }
    let response = match parse_response(&auth_payload) {
        Ok(response) => response,
        Err(error) => {
            // Go writes parser failures through the ordinary error boundary:
            // malformed packets are 1105/`malform packet error`, while the
            // connection-attribute hard limit retains its explicit text.
            let message = error.client_error_message();
            return rejected_login(
                events,
                &mut output,
                reply_sequence,
                &login_error(ER_UNKNOWN_ERROR, *b"HY000", message.into_owned()),
                true,
                connection_id,
                *commands,
            );
        }
    };
    let zstd_level = response.zstd_level;
    // Handshake parsing is byte-authoritative, matching Go strings. The
    // configured account/session owners are UTF-8-native today, so conversion
    // is explicit at that boundary rather than silently replacing bytes in
    // the protocol parser.
    let mut response_user = response.user.to_string_lossy().into_owned();
    let response_db_name = response.db_name.to_string_lossy().into_owned();
    // Multi-keyspace serving (design §4): the user name's `<keyspace>.`
    // prefix selects the keyspace before any authentication decision, and
    // the rest of the login and the session run against that keyspace's
    // accounts and factory. A keyspace that cannot be served answers like a
    // failed login, so its existence is not revealed.
    let routed;
    let mut admission = None;
    let (factory, users) = match router {
        None => (factory, users),
        Some(router) => match router.route(&response_user, connection_id, greeting) {
            Some((keyspace, ticket)) => {
                routed = keyspace;
                admission = ticket;
                (routed.0.as_ref(), routed.1.as_ref())
            }
            None => {
                return rejected_login(
                    events,
                    &mut output,
                    reply_sequence,
                    &login_error(ER_ACCESS_DENIED_ERROR, *b"28000", access_denied_message(&response_user, &peer_addr.host(), &response.auth)),
                    response.capability & CLIENT_PROTOCOL_41 != 0,
                    connection_id,
                    *commands,
                );
            }
        },
    };
    // Go rejects an insecure transport immediately after parsing the full
    // handshake response, before selecting an account plugin or sending an
    // AuthSwitchRequest. Keep the returned token so the account verifier
    // consumes this exact live-global decision instead of reading it again
    // after an interactive auth exchange.
    let gateway_tls = gateway_tls_of(response.capability, &response.attrs);
    // Go `cc.tlsConnState`.
    let tls_state = gateway_tls.clone().or_else(|| socket.tls_connection_state());
    let transport = if peer_addr.is_unix_socket() {
        TransportKind::UnixSocket
    } else if socket.is_tls() {
        TransportKind::DirectTls
    } else if gateway_tls.is_some() {
        TransportKind::GatewayTls
    } else {
        TransportKind::PlainTcp
    };
    let transport_admission = match users.admit_transport(transport) {
        Ok(admission) => admission
            .with_verified_client_certificate(socket.has_verified_client_certificate())
            .with_tls_peer(socket.verified_tls_peer()),
        Err(_) => {
            return rejected_login(
                events,
                &mut output,
                reply_sequence,
                &login_error(ER_SECURE_TRANSPORT_REQUIRED, *b"HY000", SECURE_TRANSPORT_REQUIRED_MESSAGE),
                response.capability & CLIENT_PROTOCOL_41 != 0,
                connection_id,
                *commands,
            );
        }
    };
    let capabilities = match negotiate_capabilities(response.capability, server_capabilities) {
        Ok(capabilities) => capabilities,
        Err(_error) => {
            return rejected_login(
                events,
                &mut output,
                reply_sequence,
                &login_error(ER_ACCESS_DENIED_ERROR, *b"28000", access_denied_message(&response_user, &peer_addr.host(), &response.auth)),
                response.capability & CLIENT_PROTOCOL_41 != 0,
                connection_id,
                *commands,
            );
        }
    };
    let protocol_41 = capabilities & CLIENT_PROTOCOL_41 != 0;
    if !protocol_41 {
        return rejected_login(
            events,
            &mut output,
            reply_sequence,
            &login_error(ER_ACCESS_DENIED_ERROR, *b"28000", access_denied_message(&response_user, &peer_addr.host(), &response.auth)),
            protocol_41,
            connection_id,
            *commands,
        );
    }
    // Go `handleAuthPlugin` / `authSwitchRequest`: executable extension plugins.
    let extensions = &events.extensions;
    events.info.connection_info.user = response_user.clone();
    events.info.connection_info.db = response_db_name.clone();
    events.info.connection_info.attributes = response
        .attrs
        .iter()
        .map(|(k, v)| {
            (
                k.to_string_lossy().into_owned(),
                v.to_string_lossy().into_owned(),
            )
        })
        .collect();
    let (conn_type, conn_tls_state) = conn_type_and_tls_state(&peer_addr, tls_state.as_ref());
    events.info.connection_info.connection_type = conn_type.to_owned();
    if let Some(state) = conn_tls_state {
        events.info.connection_info.ssl_version = match state.version {
            0x0303 => "TLSv1.2".into(),
            0x0304 => "TLSv1.3".into(),
            v => format!("Unknown TLS version: {v}"),
        };
    }
    let plugin_auth = capabilities & CLIENT_PLUGIN_AUTH != 0;
    let mut response_sequence = reply_sequence;
    // Go `cc.authPlugin`: the plugin the greeting advertised, until a switch.
    let mut auth_plugin = server_plugin.clone();
    // The routed keyspace's identity: the login resolves names under its
    // username policy, not the process's configured keyspace's.
    let keyspace = factory
        .keyspace_context()
        .unwrap_or_else(|| Arc::new(tidb_keyspace::KeyspaceContext::unbound()));
    // On a multi-keyspace node the connection's records carry its tenant
    // (design §6.1); its thread serves it to the end.
    let _tenant = tidb_keyspace::is_multi_keyspace_mode().then(|| tidb_logutil::enter_tenant(keyspace.name()));
    if tidb_keyspace::is_multi_keyspace_mode() {
        keyspace.name().clone_into(&mut output.keyspace);
    }
    // ... and its CPU (the goroutine's tenant, inherited by its packet
    // reader and helpers); a single-keyspace node tags nothing.
    let _cpu_tenant = tidb_keyspace::is_multi_keyspace_mode().then(|| {
        tidb_goruntime::proc::enter_tenant(tidb_goruntime::tenant::register(keyspace.name(), keyspace.id()))
    });
    let facts = AuthFacts {
        keyspace: &keyspace,
        users,
        extensions,
        salt: &salt,
        peer_addr: &peer_addr,
        stream: &stream_for_watch,
        clients,
        user_resource,
        transport_admission: transport_admission.clone(),
        tls_state: tls_state.clone(),
        logger: logger.clone(),
    };
    let authenticated = authenticate(
        &mut AuthExchange {
            reader: &mut reader,
            output: &mut output,
            sequence: &mut response_sequence,
        },
        &facts,
        true,
        &mut response_user,
        &response.auth,
        String::from_utf8_lossy(response.auth_plugin.as_bytes()).into_owned(),
        plugin_auth,
        &mut auth_plugin,
        &mut events.info.connection_info.auth_method,
    );
    let cc_auth_plugin = std::cell::RefCell::new(auth_plugin);
    // Go `matchIdentityWithVariants` sets `cc.user` to the matched Starter
    // variant, so everything after it names the stored account.
    if events.info.connection_info.user != response_user {
        events.info.connection_info.user = response_user.clone();
    }
    let identity = match authenticated {
        Ok(identity) => identity,
        Err(AuthRefusal::Login(error)) => {
            return rejected_login(
                events,
                &mut output,
                response_sequence,
                &error,
                protocol_41,
                connection_id,
                *commands,
            );
        }
        Err(AuthRefusal::Io(error)) => return Err(error),
        Err(AuthRefusal::Storage(error)) => {
            events.refuse(&error);
            if !error.is_result_undetermined() {
                write_error(
                    &mut output,
                    response_sequence,
                    error.code,
                    error.state,
                    error.message,
                    protocol_41,
                )?;
            }
            return Ok(ConnectionReport {
                connection_id,
                queries: 0,
                commands: *commands,
                exit: ConnectionExit::AuthenticationRejected,
            });
        }
    };
    // The KILL handle is bound to this connection's own socket, so a `KILL`
    // reaching a connection that is idle between commands wakes it up rather
    // than leaving the row in the process list until the client happens to
    // send something.
    // Go `conn.attrs[tidbGatewayAttrsConnKey]`.
    let gateway_conn_id = response
        .attrs
        .iter()
        .find(|(key, _)| key.to_string_lossy() == crate::standby_node::TIDB_GATEWAY_ATTRS_CONN_KEY)
        .map(|(_, value)| value.to_string_lossy().into_owned())
        .unwrap_or_default();
    let close_keyspace = keyspace.name().to_owned();
    let close = ConnectionClose::with_wake(move |normal_close_msg| {
        let _ = stream_for_close.shutdown(std::net::Shutdown::Both);
        crate::standby_node::record_killed_conn_normal_close(&close_keyspace, &gateway_conn_id, normal_close_msg);
    });
    // With mysql --compression-algorithms=zlib,zstd both flags are set, the
    // result is Zlib.
    let (compression, compression_algorithm) = if capabilities & CLIENT_COMPRESS != 0 {
        (CompressionAlgorithm::Zlib, tidb_mysql::consts::CompressionZlib)
    } else if capabilities & CLIENT_ZSTD_COMPRESSION_ALGORITHM != 0 {
        (CompressionAlgorithm::Zstd, tidb_mysql::consts::CompressionZstd)
    } else {
        (CompressionAlgorithm::None, tidb_mysql::consts::CompressionNone)
    };
    let (auth_user, auth_host) = (identity.username().to_owned(), identity.host().to_owned());
    let session_context = SessionContext {
        connection_id,
        peer_addr,
        identity,
        client_capability: capabilities,
        tls_state: tls_state.clone(),
        compression_algorithm,
        compression_level: zstd_level,
        cancellation: cancellation.clone(),
        close: close.clone(),
    };
    events.info.connection_info.auth_method = session_context.identity.auth_plugin().to_owned();
    // The server has work now (see `hold_huge_heap`).
    tidb_goruntime::huge_text::allow_huge_heap();
    let handshake_collation = response.collation;
    // Opening the session registers the connection in its keyspace's
    // process list. A multi-keyspace keyspace registers it only while its
    // server-ID reservation still holds the ID the connection was greeted
    // with, with no drain since routing (design §6.6); otherwise the login
    // fails as routing would have, and nothing is registered.
    let opened = match &admission {
        None => Some(open_session_with_collation(factory, session_context.clone(), handshake_collation)),
        Some(ticket) => ticket.register(|| open_session_with_collation(factory, session_context.clone(), handshake_collation)),
    };
    let Some(opened) = opened else {
        return rejected_login(
            events,
            &mut output,
            response_sequence,
            &login_error(ER_ACCESS_DENIED_ERROR, *b"28000", access_denied_message(&response_user, &peer_addr.host(), &response.auth)),
            protocol_41,
            connection_id,
            *commands,
        );
    };
    let mut engine = match opened {
        Ok(session) => session,
        Err(error) => {
            // Go opens the session in `checkAuthPlugin`, whose failure it
            // logs so.
            if plugin_auth {
                logger.warn("failed to check the user authplugin", &[crate::zap_error(error.error_string())]);
            }
            return refuse_connection(
                events, &mut output, response_sequence, &error, protocol_41, connection_id, *commands, ConnectionExit::SessionRejected,
            );
        }
    };
    // Go `userForErrorStats`: the client's user name need not exist before the
    // login succeeds, so the errors before that count for the empty user.
    output.set_user(response_user.clone());
    // Go `clientConn.connectInfo`: the handshake's attributes ride the
    // session's `ConnectionInfo`.
    engine.set_connection_attributes(
        response
            .attrs
            .iter()
            .map(|(key, value)| {
                (
                    key.to_string_lossy().into_owned(),
                    value.to_string_lossy().into_owned(),
                )
            })
            .collect(),
    );
    engine.set_extensions(
        events.extensions.clone(),
        events.info.connection_info.clone(),
    );
    engine.attach_client_conn_writer();
    // Go's `openSessionAndDoAuth`: the handshake's initial database is applied
    // before the connection is reported ready, and a schema that does not
    // exist ends the connection with its own errno rather than the OK packet.
    // A handshake that carried no database leaves the session's empty
    // `CurrentDB` as it is.
    if !response_db_name.is_empty() {
        if let Err(error) = engine.select_database(&response_db_name) {
            logger.warn("open new session or authentication failure", &[crate::zap_error(error.error_string())]);
            return refuse_connection(
                events, &mut output, response_sequence, &error, protocol_41, connection_id, *commands, ConnectionExit::SessionRejected,
            );
        }
    }
    // Go `handshake`: the client is disconnected when `init_connect` fails.
    if let Err(error) =
        crate::init_connect::init_connect(&mut engine, connection_id, &response_user, &peer_addr.host())
    {
        return refuse_connection(
            events, &mut output, response_sequence, &error, protocol_41, connection_id, *commands, ConnectionExit::SessionRejected,
        );
    }
    write_ok(
        &mut output,
        response_sequence,
        &engine,
        protocol_41,
    )?;
    events.handshaken = true;
    // Go `onConn`: past the handshake, the connection counts against its
    // account's `max_user_connections` until it ends.
    let _user_connection = match user_resource.enter(users, &auth_user, &auth_host) {
        Ok(user_connection) => user_connection,
        Err(error) => {
            tidb_logutil::with_conn_id(&tidb_logutil::bg_logger(), connection_id).warn(
                "failed to increase the count of connections",
                &[
                    tidb_log::Field::new("error", tidb_log::Value::Str(error.message)),
                    tidb_log::Field::new("remote addr", tidb_log::Value::Str(peer_addr.remote_addr().to_string())),
                ],
            );
            return Ok(ConnectionReport {
                connection_id,
                queries: 0,
                commands: *commands,
                exit: ConnectionExit::SessionRejected,
            });
        }
    };

    // Go `onConn`: `s.registerConn(conn)` until the connection ends.
    let _client = clients.register_conn();
    events.accepted = true;
    if let Some(info) = engine.extension_connection_event_info() {
        events.info = info;
    }
    events.emit(tidb_extension::ConnEventTp::HandshakeAccepted);
    log_connection_event(&engine, connection_id, &peer_addr, tls_state.as_ref(), "login_success");
    // Go `SessionVars.User`: the user name the connection logged in with and
    // the account it runs as, which COM_CHANGE_USER replaces and a reset
    // matches again.
    let current_user = std::cell::RefCell::new((response_user.clone(), session_context.identity.clone()));
    let connection_attributes: std::collections::BTreeMap<String, String> = response
        .attrs
        .iter()
        .map(|(key, value)| (key.to_string_lossy().into_owned(), value.to_string_lossy().into_owned()))
        .collect();
    let reset_session = |engine: &mut F::Session,
                         prepared: &mut PreparedStatementRegistry,
                         db: &str|
     -> Result<(), MysqlError> {
        let mut context = session_context.clone();
        let (user, identity) = current_user.borrow().clone();
        let identity = users
            .match_again(&identity, &user, &session_context.peer_addr.host())
            .ok_or_else(|| MysqlError::unknown("Could not reset connection"))?;
        context.identity = identity.clone();
        // A multi-keyspace keyspace registers the session as the login did,
        // under the identity the connection was greeted with (design §6.6).
        let replacement = match &admission {
            None => factory.open_session(context)?,
            Some(ticket) => ticket.register(|| factory.open_session(context)).unwrap_or_else(|| {
                let host = session_context.peer_addr.host();
                Err(MysqlError::new(ER_ACCESS_DENIED_ERROR, *b"28000", access_denied_message(&user, &host, &[])))
            })?,
        };
        engine.close_for_reset();
        *prepared = PreparedStatementRegistry::default();
        *engine = replacement;
        current_user.borrow_mut().1 = identity;
        engine.set_collation(handshake_collation)?;
        engine.auth_without_verification();
        engine.set_connection_attributes(connection_attributes.clone());
        engine.attach_client_conn_writer();
        if db.is_empty() {
            Ok(())
        } else {
            engine.select_database(db)
        }
    };

    // Go `handleChangeUser`: the new account authenticates over the command
    // codec; on success its session replaces the connection's
    // (`handleCommonConnectionReset`), on failure the old one stays.
    let change_user = |engine: &mut F::Session,
                       reader: &mut PacketIo,
                       output: &mut PacketIoWriter<ClientErrorRecordingOutput<ClientStream>>,
                       data: &[u8],
                       events: &mut ConnectionExtensions|
     -> Result<Option<(String, String)>, MysqlConnectionError> {
        use tidb_server_internal_util::parse_null_term_string;
        let mut sequence = 1_u8;
        let malformed = |output: &mut PacketIoWriter<ClientErrorRecordingOutput<ClientStream>>| {
            write_malformed_packet(output, protocol_41)
        };
        let (user, data) = parse_null_term_string(data);
        let mut new_user = String::from_utf8_lossy(user).into_owned();
        let Some((&pass_len, data)) = data.split_first() else {
            return malformed(output).map(|()| None);
        };
        let pass_len = usize::from(pass_len);
        if pass_len > data.len() {
            return malformed(output).map(|()| None);
        }
        let (pass, data) = data.split_at(pass_len);
        let (db_name, mut data) = parse_null_term_string(data);
        let new_db_name = String::from_utf8_lossy(db_name).into_owned();
        let mut plugin_name = String::new();
        if !data.is_empty() {
            // skip character set
            if capabilities & CLIENT_PROTOCOL_41 != 0 && data.len() >= 2 {
                data = &data[2..];
            }
            if capabilities & CLIENT_PLUGIN_AUTH != 0 && !data.is_empty() {
                plugin_name = String::from_utf8_lossy(parse_null_term_string(data).0).into_owned();
            }
        }
        // Go `openSession`'s `checkConnectionCount`, before the plugin check.
        if let Err(error) = clients.check_connection_count() {
            return write_query_error_at(output, sequence, &error, protocol_41).map(|()| None);
        }
        if let Some(val) = tidb_failpoint::eval("github.com/pingcap/tidb/pkg/server/ChangeUserAuthSwitch") {
            let error = MysqlError::unknown(val.string());
            return write_query_error_at(output, sequence, &error, protocol_41).map(|()| None);
        }
        // The new account is the connection's keyspace's: its accounts and
        // username policy answer for a name another keyspace's prefix names.
        let facts = AuthFacts {
            keyspace: &keyspace,
            users,
            extensions: &events.extensions,
            salt: &salt,
            peer_addr: &session_context.peer_addr,
            stream: &stream_for_watch,
            clients,
            user_resource,
            transport_admission: transport_admission.clone(),
            tls_state: session_context.tls_state.clone(),
            logger: tidb_logutil::with_conn_id(&tidb_logutil::bg_logger(), connection_id),
        };
        // Go restores `cc.authPlugin` when the change fails.
        let mut auth_plugin = cc_auth_plugin.borrow().clone();
        let mut auth_method = events.info.connection_info.auth_method.clone();
        let authenticated = authenticate(
            &mut AuthExchange {
                reader,
                output: &mut *output,
                sequence: &mut sequence,
            },
            &facts,
            false,
            &mut new_user,
            pass,
            plugin_name,
            capabilities & CLIENT_PLUGIN_AUTH != 0,
            &mut auth_plugin,
            &mut auth_method,
        );
        let identity = match authenticated {
            Ok(identity) => identity,
            Err(AuthRefusal::Io(error)) => return Err(error),
            Err(AuthRefusal::Login(error) | AuthRefusal::Storage(error)) => {
                return write_query_error_at(output, sequence, &error, protocol_41).map(|()| None);
            }
        };
        let mut context = session_context.clone();
        context.identity = identity.clone();
        let mut info = events.info.connection_info.clone();
        info.user.clone_from(&new_user);
        info.db.clone_from(&new_db_name);
        info.auth_method.clone_from(&auth_plugin);
        // Go `openSession` + `openSessionAndDoAuth`: the handshake's
        // collation and attributes, then the requested database.
        // A multi-keyspace keyspace registers the session as the login did,
        // under the identity the connection was greeted with (design §6.6).
        let opened = match &admission {
            None => factory.open_session(context),
            Some(ticket) => ticket.register(|| factory.open_session(context)).unwrap_or_else(|| {
                let host = session_context.peer_addr.host();
                Err(MysqlError::new(ER_ACCESS_DENIED_ERROR, *b"28000", access_denied_message(&new_user, &host, pass)))
            }),
        };
        let replacement = opened.and_then(|mut replacement| {
            let setup = replacement.set_collation(handshake_collation).and_then(|()| {
                replacement.set_connection_attributes(connection_attributes.clone());
                replacement.set_extensions(events.extensions.clone(), info.clone());
                replacement.attach_client_conn_writer();
                if new_db_name.is_empty() {
                    Ok(())
                } else {
                    replacement.select_database(&new_db_name)
                }
            });
            match setup {
                Ok(()) => Ok(replacement),
                Err(error) => {
                    replacement.close_for_reset();
                    Err(error)
                }
            }
        });
        let replacement = match replacement {
            Ok(replacement) => replacement,
            Err(error) => {
                return write_query_error_at(output, sequence, &error, protocol_41).map(|()| None);
            }
        };
        engine.close_for_reset();
        *engine = replacement;
        *current_user.borrow_mut() = (new_user.clone(), identity);
        output.get_mut().set_user(new_user.clone());
        *cc_auth_plugin.borrow_mut() = auth_plugin;
        events.info.connection_info = info;
        // Go `handleCommonConnectionReset`.
        if let Some(info) = engine.extension_connection_event_info() {
            events.info = info;
        }
        events.emit(tidb_extension::ConnEventTp::Reset);
        write_ok(output, sequence, &*engine, protocol_41)?;
        Ok(Some((new_user, new_db_name)))
    };

    // Authentication is always ordinary MySQL packet I/O. Only after its OK
    // has been flushed does Go activate the negotiated command codec. Keep
    // that one transition here, where both read and write directions are
    // still owned together.
    // Go `onConn`: the handshake is complete, so the buffered command stream
    // starts (`pkt.StartReadLoop`), below compression and after TLS can no
    // longer consume raw bytes.
    let mut reader = PacketIo::start(reader.into_inner(), compression).map_err(MysqlConnectionError::Io)?;
    reader.set_max_allowed_packet(runtime.max_allowed_packet);
    let mut output = PacketIoWriter::new(output, compression)?;
    output.set_zstd_level(zstd_level);

    // The connection-lifetime half of the framing, and ALL of it: only the
    // capabilities negotiated at handshake live this long. The status word and
    // the warning count are per-statement facts Go re-reads off the session at
    // every `writeOkWith`/`writeEOF`, so neither is cached here -- caching the
    // status is precisely what reported `autocommit` to a client that had an
    // open transaction, and cost it the transaction's writes.
    let framing = WireFraming {
        deprecate_eof: capabilities & CLIENT_DEPRECATE_EOF != 0,
        protocol_41,
    };
    CommandConnection {
        prepared: PreparedStatementRegistry::default(),
        engine,
        reader,
        output,
        close,
        client_registration: runtime.client_registration.take(),
        connection_id,
    }
    .run(CommandContext {
        connection_id,
        commands,
        command_limiter,
        capabilities,
        framing,
        cancellation,
        events,
        reset_session: &reset_session,
        change_user: &change_user,
        conn_info: ConnInfo {
            addr: peer_addr.remote_addr(),
            peer: peer_addr,
            tls_state,
            collation: handshake_collation,
            user: response_user.clone(),
            db: response_db_name.clone(),
        },
        keyspace_name: keyspace.name().to_owned(),
    })
}

impl ConnInfo {
    /// Go `clientConn.addConnMetrics`: a TLS connection that logged in counts
    /// its negotiated version and cipher.
    fn add_conn_metrics(&self) {
        if let Some(state) = &self.tls_state {
            tidb_metrics::server::TLS_VERSION.with_label_values(&[&tidb_tls::version_name(state.version)]).inc();
            tidb_metrics::server::TLS_CIPHER
                .with_label_values(&[&tidb_tls::cipher_suite_name(state.cipher_suite)])
                .inc();
        }
    }
}

/// The connection's liveness callback (Go `clientConn.isConnectionAlive`),
/// called from SQLKiller checkpoints on any thread.
type ConnectionAliveFn = Arc<dyn Fn() -> bool + Send + Sync>;

/// Clears the statement's liveness probe when the statement ends (Go's
/// `clearConnectionAlive`).
struct ConnectionAliveGuard {
    killer: Arc<tidb_sqlkiller::SqlKiller>,
    registration: Option<tidb_sqlkiller::ConnectionAliveRegistration>,
}

impl Drop for ConnectionAliveGuard {
    fn drop(&mut self) {
        if let Some(registration) = self.registration.take() {
            self.killer.clear_is_connection_alive(registration);
        }
    }
}

/// Go `clientConn.connTypeAndTLSState`: the connection type, and the TLS
/// state when the connection itself uses TLS. A gateway's TLS state forwarded
/// over a Unix socket is not the connection's.
fn conn_type_and_tls_state<'a>(
    peer: &PeerAddress,
    tls_state: Option<&'a tidb_variable::vars::TlsConnectionState>,
) -> (&'static str, Option<&'a tidb_variable::vars::TlsConnectionState>) {
    use tidb_variable::connection_info::{CONN_TYPE_SOCKET, CONN_TYPE_TLS, CONN_TYPE_UNIX_SOCKET};
    match tls_state {
        _ if peer.is_unix_socket() => (CONN_TYPE_UNIX_SOCKET, None),
        Some(state) => (CONN_TYPE_TLS, Some(state)),
        None => (CONN_TYPE_SOCKET, None),
    }
}

/// Go `clientConn.logConnectionEvent`: the connection's login and logout,
/// under `tidb_enable_connection_event_log`.
fn log_connection_event<S: QuerySession>(
    engine: &S,
    connection_id: u64,
    peer: &PeerAddress,
    tls_state: Option<&tidb_variable::vars::TlsConnectionState>,
    event: &str,
) {
    if !tidb_vardef::ENABLE_CONNECTION_EVENT_LOG.load(std::sync::atomic::Ordering::SeqCst) {
        return;
    }
    let (conn_type, _) = conn_type_and_tls_state(peer, tls_state);
    // Read the TLS state even for a Unix socket connection: in Starter mode
    // the gateway forwards its TLS state over the socket, and Ssl_version and
    // Ssl_cipher report it as well.
    let (tls_version, cipher_suite) = tls_state.map_or_else(Default::default, |state| {
        (tidb_tls::version_name(state.version), tidb_tls::cipher_suite_name(state.cipher_suite).to_owned())
    });
    tidb_logutil::with_conn_id(&tidb_logutil::bg_logger(), connection_id).info(
        "connection event",
        &[
            tidb_log::Field::new("event", tidb_log::Value::Str(event.to_owned())),
            tidb_log::Field::new("user", tidb_log::Value::Str(engine.session_user_for_log())),
            tidb_log::Field::new("remoteAddr", tidb_log::Value::Str(peer.remote_addr())),
            tidb_log::Field::new("connectionType", tidb_log::Value::Str(conn_type.to_owned())),
            tidb_log::Field::new("tlsVersion", tidb_log::Value::Str(tls_version)),
            tidb_log::Field::new("cipherSuite", tidb_log::Value::Str(cipher_suite)),
        ],
    );
}

/// Go `clientConn.setSQLKillerConnectionAlive`: installs the probe on the
/// session's SQL killer, which checks it at its own execution checkpoints
/// (`HandleSignal`, at most once a second) -- no background monitor, so a
/// short statement pays nothing.
fn set_sql_killer_connection_alive<S: QuerySession>(
    engine: &S,
    probe: &ConnectionAliveFn,
) -> Option<ConnectionAliveGuard> {
    let killer = engine.sql_killer()?;
    let registration = killer.set_is_connection_alive(Arc::clone(probe));
    Some(ConnectionAliveGuard {
        killer,
        registration: Some(registration),
    })
}

/// Go clientConn retains its session, statements and PacketIO until Run's
/// recovery has attempted the error response. A raw socket cannot replace this
/// writer: its codec, pending bytes and sequence belong to the same connection.
struct CommandConnection<S: QuerySession> {
    prepared: PreparedStatementRegistry,
    engine: S,
    reader: PacketIo,
    output: PacketIoWriter<ClientErrorRecordingOutput<ClientStream>>,
    close: ConnectionClose,
    /// Go `s.clients[cc.connectionID]`, deleted by `clientConn.Close`.
    client_registration: Option<crate::sql_node::ActiveSocketRegistration>,
    connection_id: u64,
}

/// Go `handleChangeUser` over the connection's command codec: the new
/// user and database on success (its error packet or OK already written).
type ChangeUser<'a, S> = dyn Fn(
        &mut S,
        &mut PacketIo,
        &mut PacketIoWriter<ClientErrorRecordingOutput<ClientStream>>,
        &[u8],
        &mut ConnectionExtensions,
    ) -> Result<Option<(String, String)>, MysqlConnectionError>
    + 'a;

/// Go `handleResetConnection`: a new session for the same user, on the
/// database in the last argument (Go's `cc.dbname`).
type ResetSession<'a, S> = dyn Fn(&mut S, &mut PreparedStatementRegistry, &str) -> Result<(), MysqlError> + 'a;

struct CommandContext<'a, S: QuerySession> {
    events: &'a mut ConnectionExtensions,
    reset_session: &'a ResetSession<'a, S>,
    change_user: &'a ChangeUser<'a, S>,
    connection_id: u64,
    commands: &'a mut ConnectionCommandCounts,
    command_limiter: &'a CommandLimiter,
    capabilities: u32,
    framing: WireFraming,
    cancellation: ConnectionCancellation,
    conn_info: ConnInfo,
    /// The keyspace the connection was routed to (Go
    /// `keyspace.GetKeyspaceNameBySettings()` for its session).
    keyspace_name: String,
}

/// The handshake facts Go's `clientConn.String()` prints.
struct ConnInfo {
    /// `bufReadConn.RemoteAddr()`.
    addr: String,
    /// The same address and `cc.isUnixSocket`.
    peer: PeerAddress,
    /// `cc.getTLSState()`.
    tls_state: Option<tidb_variable::vars::TlsConnectionState>,
    /// The handshake's collation id (`cc.collation`).
    collation: u8,
    /// The handshake's user (`cc.user`).
    user: String,
    /// The database that the handshake, COM_INIT_DB or COM_CHANGE_USER chose
    /// (`cc.dbname`), which a reset restores; a `USE` statement leaves it.
    db: String,
}

/// Go `clientConn.dispatch`'s profiler labels: TopSQL's connection and
/// statement id (`AttachAndRegisterProcessInfo`), and `tidb_pprof_sql_cpu`'s
/// `sql` label. Returns the thread's labels to restore when the command ends
/// (Go's deferred `pprof.SetGoroutineLabels`), when any were set.
#[allow(clippy::option_option)]
fn attach_dispatch_labels<S: QuerySession>(
    engine: &mut S,
    connection_id: u64,
    payload: &[u8],
    prepared: &PreparedStatementRegistry,
) -> Option<Option<tidb_cpuprofile::labels::LabelSet>> {
    let raw = tidb_cpuprofile::labels::goroutine_labels();
    let mut restore = None;
    let mut ctx = raw.clone();
    if tidb_topsql_state::top_profiling_enabled() {
        if let Some(usages) = engine.sql_cpu_usages() {
            restore = Some(raw.clone());
            let sql_id = usages.alloc_new_sql_id();
            ctx = Some(tidb_topsql::attach_and_register_process_info(ctx, connection_id, sql_id));
        }
    }
    if tidb_vardef::ENABLE_P_PROF_SQLCPU.load(std::sync::atomic::Ordering::SeqCst) {
        let label = pprof_label(engine, payload, prepared);
        if !label.is_empty() {
            restore.get_or_insert_with(|| raw.clone());
            let ctx = tidb_cpuprofile::labels::with_labels(ctx.as_ref(), &[("sql", label)]);
            tidb_cpuprofile::labels::set_goroutine_labels(Some(ctx));
        }
    }
    restore
}

/// Go `getLastStmtInConn.PProfLabel`. A session-less engine (the protocol
/// tests' fakes) labels nothing.
#[inline(never)] // seldom run: kept out of its hot caller
fn pprof_label<S: QuerySession>(engine: &mut S, payload: &[u8], prepared: &PreparedStatementRegistry) -> String {
    let Some((&command, data)) = payload.split_first() else {
        return String::new();
    };
    let Some(session) = engine.migration_session() else {
        return String::new();
    };
    match command {
        tidb_mysql::consts::ComInitDB => "UseDB".to_owned(),
        tidb_mysql::consts::ComFieldList => "ListFields".to_owned(),
        tidb_mysql::consts::ComStmtClose => "CloseStmt".to_owned(),
        tidb_mysql::consts::ComStmtReset => "ResetStmt".to_owned(),
        tidb_mysql::consts::ComQuery | tidb_mysql::consts::ComStmtPrepare => {
            session.pprof_label_sql(&String::from_utf8_lossy(data), false)
        }
        tidb_mysql::consts::ComStmtExecute | tidb_mysql::consts::ComStmtFetch => {
            let id = data.get(..4).map_or(0, |id| u32::from_le_bytes([id[0], id[1], id[2], id[3]]));
            // Go `preparedStmt2StringNoArgs`.
            let text: std::borrow::Cow<'_, str> = match prepared.statements.get(&id) {
                Some(statement) => std::borrow::Cow::Borrowed(statement.statement.sql()),
                None => format!("prepared statement not found, ID: {id}").into(),
            };
            session.pprof_label_sql(&text, true)
        }
        _ => String::new(),
    }
}

/// Go `clientConn.Run`'s log for a dispatch that answered an error
/// (`pkg/server/conn.go:1305-1337`): NOWAIT's expected refusal and the
/// MySQL client's `select $$` probe at debug level, every other failure as a
/// `command dispatched failed` warning carrying `errStrForLog(err)` -- the
/// error's `Error()` text, class prefix included.
#[cold]
#[inline(never)]
fn log_dispatch_failure<S: QuerySession>(
    engine: &mut S,
    connection_id: u64,
    conn_info: &ConnInfo,
    payload: &[u8],
    prepared: &PreparedStatementRegistry,
    error: &MysqlError,
) {
    // Go `logutil.Logger(ctx)`.
    let logger = tidb_logutil::with_session_alias(
        &tidb_logutil::with_conn_id(&tidb_logutil::bg_logger(), connection_id),
        engine.session_alias(),
    );
    if error.identity
        == Some(tidb_kv::tikv_errors::ERR_LOCK_ACQUIRE_FAIL_AND_NO_WAIT_SET.identity())
    {
        logger.debug(
            "Expected error for FOR UPDATE NOWAIT",
            &[crate::zap_error(error.error_string())],
        );
        return;
    }
    let status = engine.wire_status().bits();
    let command = payload.first().copied().unwrap_or(0);
    let command_name = tidb_mysql::consts::COMMAND_NAMES
        .iter()
        .find(|(code, _)| *code == command)
        .map(|(_, name)| *name);
    let data = payload.get(1..).unwrap_or_default();
    let session = engine.migration_session();
    let session = session.as_deref();
    // Go `getLastStmtInConn.String`. A session-less engine (the protocol
    // tests' fakes) has no redaction or length settings to apply.
    let statement_text = |sql: &str, prepared: bool| match session {
        Some(session) if prepared => session.prepared_stmt_2_string(sql),
        Some(session) => session.dispatch_failure_sql(sql),
        None => tidb_variable::slow_log::query_replacer(sql),
    };
    let statement_id = || {
        data.get(..4)
            .map(|id| u32::from_le_bytes([id[0], id[1], id[2], id[3]]))
            .unwrap_or(0)
    };
    let sql = match command {
        tidb_mysql::consts::ComInitDB => format!("Use {}", String::from_utf8_lossy(data)),
        tidb_mysql::consts::ComFieldList => {
            format!("ListFields {}", String::from_utf8_lossy(data))
        }
        tidb_mysql::consts::ComQuery | tidb_mysql::consts::ComStmtPrepare => {
            statement_text(&String::from_utf8_lossy(data), false)
        }
        tidb_mysql::consts::ComStmtExecute | tidb_mysql::consts::ComStmtFetch => {
            let id = statement_id();
            let text: std::borrow::Cow<'_, str> = match prepared.statements.get(&id) {
                Some(statement) => std::borrow::Cow::Borrowed(statement.statement.sql()),
                None => format!("prepared statement not found, ID: {id}").into(),
            };
            statement_text(&text, true)
        }
        tidb_mysql::consts::ComStmtClose | tidb_mysql::consts::ComStmtReset => {
            format!("{} {}", command_name.unwrap_or_default(), statement_id())
        }
        _ => command_name.map_or_else(|| String::from_utf8_lossy(data).into_owned(), str::to_owned),
    };
    if sql == "select $$" {
        logger.debug(
            "command dispatched failed for `select $$`, this is expected",
            &[],
        );
        return;
    }
    // Go `mysql.Collations[uint16(cc.collation)]`.
    let collation =
        tidb_mysql::charset::collation_name(u16::from(conn_info.collation)).unwrap_or_default();
    let fields = [
        tidb_log::Field::new(
            "connInfo",
            tidb_log::Value::Str(format!(
                "id:{connection_id}, addr:{} status:{status:b}, collation:{collation}, user:{}",
                conn_info.addr, conn_info.user
            )),
        ),
        tidb_log::Field::new(
            "command",
            tidb_log::Value::Str(command_name.unwrap_or_default().to_owned()),
        ),
        tidb_log::Field::new(
            "status",
            tidb_log::Value::Str(format!(
                "inTxn:{}, autocommit:{}",
                u8::from(status & tidb_variable::wire_status::SERVER_STATUS_IN_TRANS != 0),
                u8::from(status & tidb_variable::wire_status::SERVER_STATUS_AUTOCOMMIT != 0),
            )),
        ),
        tidb_log::Field::new("sql", tidb_log::Value::Str(sql)),
        tidb_log::Field::new(
            "txn_mode",
            tidb_log::Value::Str(session.map_or_else(
                || "OPTIMISTIC".to_owned(),
                |session| session.get_readable_txn_mode(),
            )),
        ),
        tidb_log::Field::new(
            "timestamp",
            tidb_log::Value::U64(session.map_or(0, |session| session.dispatch_failure_timestamp())),
        ),
        tidb_log::Field::new(
            "err",
            tidb_log::Value::Str(session.map_or_else(
                || error.error_string(),
                |session| session.err_str_for_log(&error.error_string(), error.identity),
            )),
        ),
    ];
    logger.warn("command dispatched failed", &fields);
}

impl<S: QuerySession> CommandConnection<S> {
    fn run(
        mut self,
        context: CommandContext<'_, S>,
    ) -> Result<ConnectionReport, MysqlConnectionError> {
        let connection_id = context.connection_id;
        let protocol_41 = context.framing.protocol_41;
        context.conn_info.add_conn_metrics();
        let events = context.events;
        let result = match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            run_connection_commands(
                &mut self,
                CommandContext {
                    events: &mut *events,
                    ..context
                },
            )
        })) {
            Ok(result) => result,
            Err(payload) => {
                let message = connection_panic_message(payload, connection_id);
                let sequence = self.output.sequence();
                // Go attempts writeError even after a partial response and
                // logs a failed write without replacing the original panic.
                if let Err(error) = write_error(
                    &mut self.output,
                    sequence,
                    ER_UNKNOWN_ERROR,
                    *b"HY000",
                    &message,
                    protocol_41,
                ) {
                    // Go `terror.Log(cc.writeError(...))`.
                    tidb_logutil::terror_log(error);
                }
                Err(MysqlConnectionError::Panicked(message))
            }
        };
        if let Some(info) = self.engine.extension_connection_event_info() {
            events.info = info;
        }
        result
    }
}

impl<S: QuerySession> Drop for CommandConnection<S> {
    fn drop(&mut self) {
        // Go `clientConn.Close`: the connection leaves `s.clients` first, so
        // a drain or `KillAllConnections` after its transport closed no longer
        // reaches it. Then closeConn closes transport before
        // statements/session. Shutdown also retires retained raw clones (KILL
        // handles and test/session refs).
        drop(self.client_registration.take());
        tidb_metrics::ddl_ingest_collector::ddl_clear_temp_index_write(self.connection_id);
        self.close.request();
    }
}

fn connection_panic_message(payload: Box<dyn std::any::Any + Send>, connection_id: u64) -> String {
    let message = tidb_logutil::panic_text(&*payload);
    // Go `clientConn.Run`'s recover: "connection running loop panic" with
    // `err` and `stack` under the connection's `conn` field.
    tidb_logutil::with_conn_id(&tidb_logutil::bg_logger(), connection_id).error(
        "connection running loop panic",
        &[
            tidb_log::Field::new("err", tidb_log::Value::Str(message.clone())),
            crate::zap_stack(),
        ],
    );
    message
}

/// Go `preprocessLoadDataLocal`'s reader builder: each [`Self::build`] has the
/// connection's file goroutine request the file and pipe its packets here.
struct ConnectionFileBuilder {
    requests: tidb_goruntime::chan::Sender<FileRequest>,
}

struct FileRequest {
    path: String,
    packets: tidb_goruntime::chan::Sender<std::io::Result<Vec<u8>>>,
}

impl tidb_executor::load_data::LoadDataReaderBuilder for ConnectionFileBuilder {
    fn build(&self, filepath: &str) -> std::io::Result<Box<dyn std::io::Read + Send>> {
        // Go `io.Pipe`: a packet is read from the client once the statement
        // took the one before it.
        let (packets, received) = tidb_goruntime::chan::bounded(0);
        self.requests
            .send(FileRequest { path: filepath.to_owned(), packets })
            .map_err(|_| std::io::Error::from(std::io::ErrorKind::BrokenPipe))?;
        Ok(Box::new(ConnectionFileReader { received, packet: std::io::Cursor::new(Vec::new()) }))
    }
}

/// The reading end of one file's pipe.
struct ConnectionFileReader {
    received: tidb_goruntime::chan::Receiver<std::io::Result<Vec<u8>>>,
    packet: std::io::Cursor<Vec<u8>>,
}

impl std::io::Read for ConnectionFileReader {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        while self.packet.position() >= self.packet.get_ref().len() as u64 {
            match self.received.recv() {
                Ok(packet) => self.packet = std::io::Cursor::new(packet?),
                // Go `PipeWriter.Close`: the end of the file.
                Err(_) => return Ok(0),
            }
        }
        self.packet.read(buf)
    }
}

/// Runs the statement that parked a client-local file request, serving the
/// file it reads from the connection (Go `preprocessLoadDataLocal` and
/// `postprocessLoadDataLocal`). Answers the statement's result and the
/// sequence of the reply's next packet.
#[allow(clippy::type_complexity)]
fn finish_local_infile_over_connection<S: QuerySession>(
    engine: &mut S,
    reader: &mut PacketIo,
    output: &mut PacketIoWriter<ClientErrorRecordingOutput<ClientStream>>,
    mut sequence: u8,
) -> Result<(Result<(), MysqlError>, u8), MysqlConnectionError> {
    tidb_goruntime::thread::scope(|scope| {
        let (requests, asked) = tidb_goruntime::chan::unbounded::<FileRequest>();
        let files = scope.spawn(move || -> Result<u8, MysqlConnectionError> {
            while let Ok(FileRequest { path, packets }) = asked.recv() {
                sequence = send_file_from_connection(reader, output, sequence, &path, &packets)?;
            }
            Ok(sequence)
        });
        // The session only borrows the builder: this drops it, which ends
        // the goroutine, also when the statement panics.
        let finished = engine.finish_local_infile(Arc::new(ConnectionFileBuilder { requests }));
        match files.join() {
            Ok(sequence) => Ok((finished, sequence?)),
            Err(panic) => std::panic::resume_unwind(panic),
        }
    })
}

/// Requests one file and pipes the client's packets into `packets`. A
/// statement that stops reading leaves the rest to be drained, so the
/// connection stays in step with the client.
fn send_file_from_connection(
    reader: &mut PacketIo,
    output: &mut PacketIoWriter<ClientErrorRecordingOutput<ClientStream>>,
    sequence: u8,
    path: &str,
    packets: &tidb_goruntime::chan::Sender<std::io::Result<Vec<u8>>>,
) -> Result<u8, MysqlConnectionError> {
    let mut request = Vec::with_capacity(path.len() + 1);
    request.push(0xfb);
    request.extend_from_slice(path.as_bytes());
    write_payload(output, sequence, &request)?;
    if let Some(compressed_sequence) = output.compressed_sequence() {
        reader.set_compressed_sequence(compressed_sequence);
    }
    reader.set_sequence(sequence.wrapping_add(1));
    let mut wanted = true;
    loop {
        let packet = match reader.read_packet() {
            Ok(packet) => packet,
            Err(error) => {
                // The statement must not take a cut file for a whole one.
                let _ = packets.send(Err(std::io::Error::other(error.to_string())));
                return Err(error.into());
            }
        };
        if packet.is_empty() {
            break;
        }
        wanted = wanted && packets.send(Ok(packet)).is_ok();
    }
    if let Some(compressed_sequence) = reader.compressed_sequence() {
        output.set_compressed_sequence(compressed_sequence);
    }
    output.set_sequence(reader.sequence());
    Ok(reader.sequence())
}

/// Go `tracing.ContextWithTraceInfo`: the connection's requests name it and
/// its session's alias.
fn trace_info_ctx(
    parent: &tikv_client::trace::TraceContext,
    connection_id: u64,
    session_alias: &str,
) -> tikv_client::trace::TraceContext {
    parent.with_source_stmt(tikv_client::proto::kvrpcpb::SourceStmt {
        connection_id,
        session_alias: session_alias.to_owned(),
        ..Default::default()
    })
}

/// Go `SessionVars.InTxn`.
fn session_in_txn<S: QuerySession>(engine: &S) -> bool {
    engine.wire_status().bits() & tidb_variable::wire_status::SERVER_STATUS_IN_TRANS != 0
}

/// Go `clientConn.handleReadPacketError`: how the connection ends when its next
/// command cannot be read.
fn handle_read_packet_error(
    keyspace_name: &str,
    error: PacketError,
    killed: bool,
    events: &ConnectionExtensions,
    reader: &PacketIo,
    output: &mut PacketIoWriter<ClientErrorRecordingOutput<ClientStream>>,
    protocol_41: bool,
) -> Result<ConnectionExit, MysqlConnectionError> {
    match error {
        // A `KILL` shuts the socket down to wake an idle connection, so the
        // read failure it causes -- including the clean end of stream the
        // shutdown produces -- is that kill, not a peer disconnect.
        _ if killed => Ok(ConnectionExit::Killed),
        PacketError::EndOfStream => Ok(ConnectionExit::PeerClosed),
        PacketError::Io(error)
            if matches!(error.kind(), std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut) =>
        {
            // A connection that sat idle past `wait_timeout` counts as
            // normally closed.
            let gateway_conn_id = events
                .info
                .connection_info
                .attributes
                .iter()
                .find(|(key, _)| key.as_str() == crate::standby_node::TIDB_GATEWAY_ATTRS_CONN_KEY)
                .map(|(_, value)| value.clone())
                .unwrap_or_default();
            crate::standby_node::set_normal_closed_conn(
                keyspace_name,
                &gateway_conn_id,
                "read packet timeout",
            );
            Err(PacketError::Io(error).into())
        }
        // A packet over `max_allowed_packet` is answered before the
        // connection ends.
        PacketError::PacketTooLarge { .. } => {
            let refused = tidb_terror::MysqlError::from_terror(
                &tidb_server_err::servererr_errors::ERR_NET_PACKET_TOO_LARGE.gen_with_stack_by_args(&[]),
            );
            output.set_sequence(reader.sequence());
            if let Some(sequence) = reader.compressed_sequence() {
                output.set_compressed_sequence(sequence);
            }
            write_query_error_at(output, reader.sequence(), &refused, protocol_41)?;
            Err(error.into())
        }
        error => Err(error.into()),
    }
}

fn run_connection_commands<S: QuerySession>(
    connection: &mut CommandConnection<S>,
    context: CommandContext<'_, S>,
) -> Result<ConnectionReport, MysqlConnectionError> {
    let CommandConnection {
        prepared,
        engine,
        reader,
        output,
        close,
        client_registration,
        connection_id: _,
    } = connection;
    let client_registration = client_registration.as_ref();
    let CommandContext {
        connection_id,
        commands,
        command_limiter,
        mut capabilities,
        framing,
        cancellation,
        mut conn_info,
        events,
        reset_session,
        keyspace_name,
        change_user,
    } = context;
    let protocol_41 = framing.protocol_41;
    // Go's `clientConn.isConnectionAlive`: one callback for the
    // connection, which each statement's probe installs.
    let connection_alive: ConnectionAliveFn = {
        let liveness = reader.liveness();
        Arc::new(move || liveness.is_alive())
    };
    let mut queries = 0_u64;
    let mut last_metrics_sql_type = "general";
    // Go `clientConn.lastActive`: the moment the previous command finished;
    // `dispatch` observes the idle gap before every command (`conn.go:1446`).
    let mut last_active = tidb_goruntime::time::Instant::now();
    // Go's `SetReadDeadline` before every packet is a netpoll bookkeeping
    // update, never a syscall. `set_read_timeout` is `setsockopt`, so the
    // socket is only rebound when `@@wait_timeout` actually changed; the
    // deadline itself still follows the session variable statement by
    // statement.
    let mut applied_read_timeout: Option<Option<std::time::Duration>> = None;
    // Go `clientConn.Run`'s `parentCtx`: the connection's trace, which every
    // command's events and dump triggers go to.
    let parent_ctx = tidb_traceevent::recorded_context(&tikv_client::trace::TraceContext::new());
    let mut trace_ctx = trace_info_ctx(&parent_ctx, connection_id, engine.session_alias());
    loop {
        // A `KILL` that arrived while the previous command ran ends the
        // connection here, before it serves another one.
        if close.is_closed() {
            return Ok(ConnectionReport {
                connection_id,
                queries,
                commands: *commands,
                exit: ConnectionExit::Killed,
            });
        }
        // Go clientConn.Run resets both counters between commands. A request
        // and its response share an envelope sequence, but the next command
        // starts a new exchange, not a continuation of the previous response.
        reader.set_compressed_sequence(0);
        let in_txn = session_in_txn(engine);
        let server_closed = ConnectionReport {
            connection_id,
            queries,
            commands: *commands,
            exit: ConnectionExit::ServerShutdown,
        };
        if let Some(registration) = client_registration {
            // Go `clientConn.Run`: close connection between txn when we are
            // going to shutdown server.
            if !in_txn && registration.in_shutdown_mode() {
                return Ok(server_closed);
            }
            registration.begin_reading(in_txn, engine.commit_wait_group());
        }
        // The previous response is flushed: what its statement evicted is
        // released while the client reads it.
        engine.release_deferred_drops();
        let wait_timeout = engine.wait_timeout();
        let read_timeout = (!wait_timeout.is_zero()).then_some(wait_timeout);
        if applied_read_timeout != Some(read_timeout) {
            reader.set_read_timeout(read_timeout);
            applied_read_timeout = Some(read_timeout);
        }
        reader.set_sequence(0);
        // Go `clientConn.readPacket`: the reader is rebound from the SESSION
        // variable before every packet, so the ceiling a client reads out of
        // `@@max_allowed_packet` is the one it is actually cut off at. This
        // node bound the reader once, from `NodeConfig`, and a server booted
        // with `max-allowed-packet = 1048576` therefore answered 67108864
        // while dropping the connection on a 2MB statement.
        if let Some(limit) = engine.max_allowed_packet() {
            reader.set_max_allowed_packet(limit);
        }
        events.reading = Some((tidb_goruntime::time::Instant::now(), wait_timeout));
        let read = reader.read_packet();
        if read.is_ok() {
            events.reading = None;
        }
        let payload = match read {
            Ok(payload) => payload,
            Err(error) => {
                let exit = handle_read_packet_error(&keyspace_name, error, close.is_closed(), events, reader, output, protocol_41)?;
                return Ok(ConnectionReport { connection_id, queries, commands: *commands, exit });
            }
        };
        if let Some(registration) = client_registration {
            registration.begin_dispatch();
            // A statement of the open transaction still runs; `BEGIN` does not.
            if !in_txn && registration.in_shutdown_mode() {
                return Ok(server_closed);
            }
        }
        output.set_sequence(reader.sequence());
        if let Some(sequence) = reader.compressed_sequence() {
            output.set_compressed_sequence(sequence);
        }
        // Go `clientConn.dispatch` calls `initResultEncoder` here, once per
        // COMMAND: `@@character_set_results` can be `SET` between two
        // statements, and the second one has to go out in the new charset.
        // An unregistered name falls back to Go's unset state, which is what
        // `initResultEncoder` does when the read fails.
        let result_charset = engine.result_charset();
        let result_encoder = ResultEncoder::new(result_charset.as_ref());
        let mut command_metrics = crate::query_metrics::CommandMetrics::start(
            payload.first().copied().unwrap_or(0),
            engine.metrics_resource_group(),
        );
        command_metrics.sql_type = last_metrics_sql_type;
        // Go `conn.go:1441-1447`: every dispatch first observes how long the
        // connection sat idle since the previous command, labeled by the
        // session's IN-TRANS status read as "0"/"1".
        {
            static IDLE_NOT_IN_TXN: std::sync::LazyLock<tikv_client::metrics::ShardedHistogram> =
                std::sync::LazyLock::new(|| {
                    tidb_metrics::server::CONN_IDLE_DURATION.with_label_values(&["0"])
                });
            static IDLE_IN_TXN: std::sync::LazyLock<tikv_client::metrics::ShardedHistogram> =
                std::sync::LazyLock::new(|| {
                    tidb_metrics::server::CONN_IDLE_DURATION.with_label_values(&["1"])
                });
            let idle = last_active.elapsed().as_secs_f64();
            if in_txn {
                IDLE_IN_TXN.observe(idle);
            } else {
                IDLE_NOT_IN_TXN.observe(idle);
            }
        }
        let _command_token = command_limiter.acquire();
        let _ = crate::connection_writers::take_query_failure();
        let raw_labels = attach_dispatch_labels(engine, connection_id, &payload, prepared);
        // Go `handleQuery`/`handleStmtExecute` defer the event even if packet I/O fails.
        let mut pending_extension: Option<(
            String,
            Option<Stmt>,
            Option<(PreparedGeneral, Vec<tidb_param::PreparedValue>)>,
        )> = None;
        WARNINGS_RECORDED.with(|recorded| recorded.set(false));
        // Go resets the ctx's trace info when the session alias changed.
        if trace_ctx.source_stmt().is_none_or(|source| source.session_alias != engine.session_alias()) {
            trace_ctx = trace_info_ctx(&parent_ctx, connection_id, engine.session_alias());
        }
        let dispatch = || -> Result<Option<ConnectionReport>, MysqlConnectionError> {
            let command = match decode_command(&payload) {
                Ok(command) => command,
                Err(error) => {
                    let error = MysqlError::new(ER_UNKNOWN_COM_ERROR, ER_UNKNOWN_COM_ERROR_STATE, error.to_string());
                    write_query_error(output, &error, protocol_41)?;
                    return Ok(None);
                }
            };
            let _query_cancellation = engine
                .query_cancellation()
                .map(|active| cancellation.install(active));
            let mut dispatch_ctx = CommandDispatchState {
                prepared,
                engine,
                reader,
                output,
                connection_id,
                commands,
                capabilities: &mut capabilities,
                framing,
                result_encoder,
                protocol_41,
                conn_info: &mut conn_info,
                events,
                reset_session,
                change_user,
                connection_alive: &connection_alive,
                queries: &mut queries,
                command_metrics: &mut command_metrics,
                pending_extension: &mut pending_extension,
                client_registration,
            };
            match command {
                Command::StmtExecute(bytes) => dispatch_ctx.handle_stmt_execute(bytes),
                Command::Query(bytes) => dispatch_ctx.handle_com_query(bytes),
                other => dispatch_ctx.handle_other_command(other),
            }
        };
        let dispatch_result = tidb_traceevent::run_recorded(&trace_ctx, dispatch);
        if let Some((sql, node, binary)) = pending_extension {
            let error = dispatch_result.as_ref().err().map(ToString::to_string);
            engine.on_extension_stmt_end(
                true,
                &sql,
                node.as_ref(),
                binary
                    .as_ref()
                    .map(|(prepared, values)| (prepared, values.as_slice())),
                error.as_deref(),
            );
        }

        if let Some(raw_labels) = raw_labels {
            tidb_cpuprofile::labels::set_goroutine_labels(raw_labels);
        }
        last_metrics_sql_type = command_metrics.sql_type;
        command_metrics.set_resource_groups(
            engine.metrics_resource_group(),
            engine.metrics_statement_resource_group(),
        );
        engine.with_statement_metrics(&mut |dbs, details| command_metrics.set_statement(dbs, details));
        if dispatch_result.is_err() {
            crate::query_metrics::record_error();
        }
        if !WARNINGS_RECORDED.with(std::cell::Cell::get) {
            record_client_warnings(&*output, &*engine);
        }
        if let Some(error) = crate::connection_writers::take_query_failure() {
            // Go `conn.go:1302`: by the error's identity (a `*terror.Error`'s
            // RFC code, else "unknown") and each database of the statement.
            let label = tidb_metrics::server::execute_error_to_label(error.identity);
            let resource_group = crate::query_metrics::current_connection_resource_group();
            engine.with_statement_metrics(&mut |dbs, _| {
                for db in dbs {
                    tidb_metrics::server::EXECUTE_ERROR_TOTAL
                        .with_label_values(&[&*label, &*db, &*resource_group])
                        .inc();
                }
            });
            log_dispatch_failure(
                engine,
                connection_id,
                &conn_info,
                &payload,
                prepared,
                &error,
            );
        }
        last_active = tidb_goruntime::time::Instant::now();
        // Go `clientConn.dispatch`'s deferred `OnConnActive`.
        if let Some(controller) = crate::standby_node::server_standby_controller() {
            controller.on_conn_active();
        }
        if let Some(report) = dispatch_result? {
            return Ok(report);
        }
    }
}

type PendingExtensionEvent = Option<(
    String,
    Option<Stmt>,
    Option<(PreparedGeneral, Vec<tidb_param::PreparedValue>)>,
)>;

struct CommandDispatchState<'a, 'b, S: QuerySession> {
    prepared: &'a mut PreparedStatementRegistry,
    engine: &'a mut S,
    reader: &'a mut PacketIo,
    output: &'a mut PacketIoWriter<ClientErrorRecordingOutput<ClientStream>>,
    connection_id: u64,
    commands: &'a mut ConnectionCommandCounts,
    capabilities: &'a mut u32,
    framing: WireFraming,
    result_encoder: ResultEncoder,
    protocol_41: bool,
    conn_info: &'a mut ConnInfo,
    events: &'a mut ConnectionExtensions,
    reset_session: &'b ResetSession<'b, S>,
    change_user: &'b ChangeUser<'b, S>,
    connection_alive: &'a ConnectionAliveFn,
    queries: &'a mut u64,
    command_metrics: &'a mut crate::query_metrics::CommandMetrics,
    pending_extension: &'a mut PendingExtensionEvent,
    client_registration: Option<&'a crate::sql_node::ActiveSocketRegistration>,
}

impl<S: QuerySession> CommandDispatchState<'_, '_, S> {
    #[inline(never)] // a frame of its own under the command loop
    fn handle_com_query(
        &mut self,
        bytes: Vec<u8>,
    ) -> Result<Option<ConnectionReport>, MysqlConnectionError> {
        let prepared = &mut *self.prepared;
        let engine = &mut *self.engine;
        let reader = &mut *self.reader;
        let output = &mut *self.output;
        let commands = &mut *self.commands;
        let capabilities = *self.capabilities;
        let protocol_41 = self.protocol_41;
        let framing = self.framing;
        let result_encoder = self.result_encoder;
        let events = &mut *self.events;
        let connection_alive = self.connection_alive;
        let queries = &mut *self.queries;
        let command_metrics = &mut *self.command_metrics;
        let pending_extension = &mut *self.pending_extension;

                    let query_started = tidb_goruntime::time::Instant::now();
                    commands.text_query_commands += 1;
                    // `decode_command` has already trimmed exactly one terminal
                    // NUL for issue 1989. Embedded and repeated NUL bytes remain
                    // parser-visible here.
                    let input_charset = engine.input_charset();
                    let sql = decode_client_sql(&bytes, input_charset.as_ref());
                    let sql = sql.as_str();
                    // Go `handleQuery` (`conn.go:1861`): the text parses as a
                    // whole, and each admitted statement runs in order. Every
                    // response but the LAST carries SERVER_MORE_RESULTS_EXISTS
                    // (`conn.go:2269`); an execution error aborts the remainder,
                    // as Go's loop returns on error.
                    let statements = engine
                        .split_statements(sql, capabilities & CLIENT_MULTI_STATEMENTS != 0);
                    // Go `addQueryMetrics`: a multi-statement COM_QUERY (even
                    // one the capability check refuses) is one `MultiStmt`
                    // command.
                    command_metrics.multi_statement = engine.in_multi_stmts();
                    let statements = match statements
                    {
                        Ok(statements) => statements,
                        Err(error) => {
                            *pending_extension = None;
                            engine.on_extension_stmt_end(
                                false,
                                sql,
                                None,
                                None,
                                Some(&error.error_string()),
                            );
                            write_query_error(output, &error, protocol_41)?;
                            return Ok(None);
                        }
                    };
                    // Go `conn.go:1874`: a text that parsed to ZERO statements —
                    // comments, whitespace, bare semicolons — answers one plain
                    // OK packet.
                    if statements.is_empty() {
                        write_ok(
                            output,
                            1,
                            &*engine,
                            protocol_41,
                        )?;
                        *queries += 1;
                        return Ok(None);
                    }
                    // Go `conn.go:1918`'s deferred `ClearValue(PointPlanKey)`:
                    // no point plan outlives the query that built it.
                    engine.set_point_plan_value(None);
                    // Go `conn.go:1908`: only pre-build point plans for a
                    // multi-statement query.
                    if statements.len() > 1 {
                        // Go `prefetchPointPlanKeys` runs before `handleStmt` and
                        // can wait on pessimistic locks, so it installs its own
                        // liveness probe (Go installs it once there are keys to
                        // read; with none, no KV request asks the killer).
                        let connection_alive_guard =
                            set_sql_killer_connection_alive(engine, &connection_alive);
                        let prefetched = engine.prefetch_point_plan_keys(&statements, sql);
                        drop(connection_alive_guard);
                        if let Err(error) = prefetched {
                            for statement in &statements {
                                let node = engine.parse_statement(statement).ok();
                                *pending_extension = None;
                                engine.on_extension_stmt_end(
                                    false,
                                    statement,
                                    node.as_ref(),
                                    None,
                                    Some(&error.error_string()),
                                );
                            }
                            write_query_error(output, &error, protocol_41)?;
                            return Ok(None);
                        }
                        // Go `conn.go:1915`: `NumOfMultiQueryHistogram`
                        // observes how many statements one multi-statement
                        // text carried.
                        tidb_metrics::server::MULTI_QUERY_NUM.observe(statements.len() as f64);
                    }
                    let last_index = statements.len().saturating_sub(1);
                    // One COM_QUERY, one packet numbering: the chained results
                    // CONTINUE the sequence rather than restarting at 1.
                    let mut sequence: u8 = 1;
                    'statements: for (statement_index, sql) in statements.iter().enumerate() {
                        // Go `conn.go:1936`: the statement's prefetched point
                        // plan, so it is not built again.
                        engine.set_point_plan_value(Some(statement_index));
                        let sql = sql.as_str();
                        let more_results = statement_index < last_index;
                        let stamp = |status: WireStatus| {
                            if more_results {
                                status.with(tidb_variable::wire_status::SERVER_STATUS_MORE_RESULTS_EXISTS)
                            } else {
                                status
                            }
                        };
                        // Go `handleQuery` parses the command ONCE and hands each
                        // node to `handleStmt`; every door below takes that node
                        // and none parses the text again.
                        let stmt = match engine.parse_statement(sql) {
                            Ok(stmt) => stmt,
                            Err(error) => {
                                // go session.go:1955-1968's parse-failure
                                // half: fresh warning context + the error row
                                // (see the session's own record_parse_failure).
                                engine.record_parse_failure(&error);
                                *pending_extension = None;
                                engine.on_extension_stmt_end(
                                    false,
                                    sql,
                                    None,
                                    None,
                                    Some(&error.error_string()),
                                );
                                write_query_error_at(output, sequence, &error, protocol_41)?;
                                break;
                            }
                        };
                        if statements.len() == 1 {
                            command_metrics.query_sql_type = query_sql_type(engine, &stmt);
                        }
                        if events.extensions.has_stmt_event_listeners() {
                            *pending_extension = Some((sql.to_owned(), Some(stmt.clone()), None));
                        }
                        if let Err(error) = prepared.session_states_handler(engine, &stmt) {
                            engine.record_parse_failure(&error);
                            *pending_extension = None;
                            engine.on_extension_stmt_end(
                                true,
                                sql,
                                Some(&stmt),
                                None,
                                Some(&error.error_string()),
                            );
                            write_query_error_at(output, sequence, &error, protocol_41)?;
                            break;
                        }
                        command_metrics.sql_type = stmt.label();
                        // Go excludes text DDL from addQueryMetrics.
                        command_metrics.skip = matches!(stmt, Stmt::Ddl(_));
                        // Go `handleStmt`: the statement runs with the connection's
                        // liveness probe on its SQL killer, cleared when it ends.
                        let _connection_alive = engine
                            .should_install_connection_alive(&stmt)
                            .then(|| set_sql_killer_connection_alive(engine, &connection_alive))
                            .flatten();
                        // Go `handleStmt`: one `ExecuteStmt`. A result set is
                        // written as rows; no result set is an OK packet, after
                        // the client's file when the statement parked a request
                        // for one (`handleLoadData`, `handleLoadStats`).
                        // Go `handleQuery`: a statement that failed before any of
                        // its rows reached the client is re-run once when its
                        // transaction answers `StmtActionRetryReady`.
                        let mut retried = false;
                        let mut was_retrying = None;
                        // Go `handleStmt`: `LOAD DATA LOCAL` may request a
                        // client file stream even when it fails, so no
                        // attempt of it is repeated (`stmtRetryUnsafe`).
                        let execute_retry_safe = !matches!(
                            &stmt,
                            Stmt::Dml(dml) if matches!(&**dml, DmlStmt::LoadData(load) if load.local)
                        );
                        let attempt_sequence = sequence;
                        'attempt: loop {
                        sequence = attempt_sequence;
                        let mut result = {
                            let executed = engine.execute_stmt(sql, &stmt);
                            match executed {
                                Ok(Some(result)) => result,
                                // Consumed here so no part of it still borrows the
                                // session below.
                                other => {
                                    if let Err(error) = other.map(drop) {
                                        let error = match stmt_retry_after_error(engine, error, execute_retry_safe, retried) {
                                            StmtRetry::Retry => {
                                                retried = true;
                                                begin_stmt_retry(engine, &mut was_retrying);
                                                engine.reopen_statement_boundary(None);
                                                continue 'attempt;
                                            }
                                            // Go: a TiFlash server timeout
                                            // falls back to TiKV, the error
                                            // carried as an Error-level
                                            // warning.
                                            StmtRetry::TiFlashFallback(error) => {
                                                retried = true;
                                                engine.set_tiflash_fallback(true);
                                                engine.reopen_statement_boundary(Some(&error));
                                                continue 'attempt;
                                            }
                                            StmtRetry::Answer(error) => error,
                                        };
                                        end_stmt_retry(engine, &mut was_retrying);
                                        if engine.compile_failed() {
                                            command_metrics.sql_type = "general";
                                        }
                                        write_query_error_at(
                                            output,
                                            sequence,
                                            &error,
                                            protocol_41,
                                        )?;
                                            *pending_extension = None;
                                            engine.on_extension_stmt_end(
                                                true,
                                                sql,
                                                Some(&stmt),
                                                None,
                                                Some(&error.error_string()),
                                            );
                                        record_client_warnings(&*output, &*engine);
                                        break 'statements;
                                    }
                                    if engine.take_local_infile_request().is_some() {
                                        if capabilities & CLIENT_LOCAL_FILES == 0 {
                                            let refused = engine.refuse_local_infile(tidb_terror::MysqlError::from_terror(
                                                    &tidb_server_err::servererr_errors::ERR_NOT_ALLOWED_COMMAND
                                                        .gen_with_stack_by_args(&[]),
                                                ));
                                            let StmtRetry::Answer(error) =
                                                stmt_retry_after_error(engine, refused, false, retried)
                                            else {
                                                unreachable!("a file transfer is never re-run");
                                            };
                                            end_stmt_retry(engine, &mut was_retrying);
                                            write_query_error_at(
                                                output,
                                                sequence,
                                                &error,
                                                protocol_41,
                                            )?;
                                                *pending_extension = None;
                                                engine.on_extension_stmt_end(
                                                    true,
                                                    sql,
                                                    Some(&stmt),
                                                    None,
                                                    Some(&error.error_string()),
                                                );
                                            record_client_warnings(&*output, &*engine);
                                            break 'statements;
                                        }
                                        let finished;
                                        (finished, sequence) =
                                            finish_local_infile_over_connection(engine, reader, output, sequence)?;
                                        if let Err(error) = finished {
                                            let StmtRetry::Answer(error) =
                                                stmt_retry_after_error(engine, error, false, retried)
                                            else {
                                                unreachable!("a file transfer is never re-run");
                                            };
                                            end_stmt_retry(engine, &mut was_retrying);
                                            write_query_error_at(
                                                output,
                                                sequence,
                                                &error,
                                                protocol_41,
                                            )?;
                                                *pending_extension = None;
                                                engine.on_extension_stmt_end(
                                                    true,
                                                    sql,
                                                    Some(&stmt),
                                                    None,
                                                    Some(&error.error_string()),
                                                );
                                            record_client_warnings(&*output, &*engine);
                                            break 'statements;
                                        }
                                    }
                                    // The re-run is over (Go restores
                                    // `Retrying` and TiFlash).
                                    end_stmt_retry(engine, &mut was_retrying);
                                    write_affected_rows_ok_with_info(
                                        output,
                                        sequence,
                                        engine.affected_rows(),
                                        engine.last_insert_id(),
                                        stamp(engine.wire_status()),
                                        engine.warning_count(),
                                        protocol_41,
                                        &engine.statement_info(),
                                    )?;
                                        *pending_extension = None;
                                        engine.on_extension_stmt_end(
                                            true,
                                            sql,
                                            Some(&stmt),
                                            None,
                                            None,
                                        );
                                    record_client_warnings(&*output, &*engine);
                                    sequence = sequence.wrapping_add(1);
                                    *queries += 1;
                                    continue 'statements;
                                }
                            }
                        };
                        let (write_result, next_sequence) = {
                            let statement_options = framing.result_set_with_output(
                                stamp(result.wire_status()),
                                result.warning_count(),
                                result.affected_rows(),
                                result.last_insert_id(),
                                result.info().to_vec(),
                                result_encoder,
                            );
                            let mut sink = TcpResultSetSink::new(output, sequence);
                            let written = write_result_set(
                                result.source(),
                                &mut sink,
                                statement_options,
                                false,
                            );
                            (written, sink.next_sequence())
                        };
                        sequence = next_sequence;
                        match write_result {
                            Ok(_) => {
                                *queries += 1;
                                drop(result);
                            }
                            Err(error) => {
                                drop(result);
                                // An error after rows reached the client is
                                // still answered (Go `clientConn.Run`), in
                                // place of the final EOF, but never retried.
                                let error = match stmt_retry_after_error(
                                    engine,
                                    error.cause,
                                    error.retryable,
                                    retried,
                                ) {
                                    StmtRetry::Retry => {
                                        retried = true;
                                        begin_stmt_retry(engine, &mut was_retrying);
                                        engine.reopen_statement_boundary(None);
                                        continue 'attempt;
                                    }
                                    StmtRetry::TiFlashFallback(error) => {
                                        retried = true;
                                        engine.set_tiflash_fallback(true);
                                        engine.reopen_statement_boundary(Some(&error));
                                        continue 'attempt;
                                    }
                                    StmtRetry::Answer(error) => error,
                                };
                                end_stmt_retry(engine, &mut was_retrying);
                                write_query_error_at(output, sequence, &error, protocol_41)?;
                                    *pending_extension = None;
                                    engine.on_extension_stmt_end(
                                        true,
                                        sql,
                                        Some(&stmt),
                                        None,
                                        Some(&error.message),
                                    );
                                record_client_warnings(&*output, &*engine);
                                break 'statements;
                            }
                        }
                        break 'attempt;
                        }
                        end_stmt_retry(engine, &mut was_retrying);
                        *pending_extension = None;
                        engine.on_extension_stmt_end(true, sql, Some(&stmt), None, None);
                        record_client_warnings(&*output, &*engine);
                    }
                    engine.set_point_plan_value(None);
                    engine.finish_multi_statements();
                    engine.finish_execute_stmt(query_started.elapsed());
                

        Ok(None)
    }

    #[inline(never)] // a frame of its own under the command loop
    fn handle_stmt_execute(
        &mut self,
        bytes: Vec<u8>,
    ) -> Result<Option<ConnectionReport>, MysqlConnectionError> {
        let prepared = &mut *self.prepared;
        let engine = &mut *self.engine;
        let output = &mut *self.output;
        let commands = &mut *self.commands;
        let protocol_41 = self.protocol_41;
        let framing = self.framing;
        let result_encoder = self.result_encoder;
        let events = &mut *self.events;
        let connection_alive = self.connection_alive;
        let queries = &mut *self.queries;
        let command_metrics = &mut *self.command_metrics;
        let pending_extension = &mut *self.pending_extension;

                    let execute_started = tidb_goruntime::time::Instant::now();
                    commands.stmt_execute_commands += 1;
                    // Go: the statement ID, the cursor flag and the iteration count.
                    if bytes.len() < 9 {
                        write_malformed_packet(output, protocol_41)?;
                        return Ok(None);
                    }
                    let statement_id = u32::from_le_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]);
                    let Some(statement) = prepared.statements.get_mut(&statement_id) else {
                        write_unknown_statement(output, statement_id, "stmt_execute", protocol_41)?;
                        return Ok(None);
                    };
                    // The statement is immutable after PREPARE.  Cloning the
                    // `Arc` keeps the registry borrow short without cloning the
                    // parser-owned AST on every execute.
                    command_metrics.sql_type = statement.metrics_label;
                    command_metrics.query_sql_type = statement.query_sql_type;
                    let _statement_label = statement.metrics_label;
                    let prepared_statement = Arc::clone(&statement.statement);
                    // The marker count is per statement: a point read owns one, a
                    // write owns one per bound column plus its handle.
                    let parameter_count = prepared_statement.parameter_count();
                    // The packet's flags, NULL bitmap and types come first in Go:
                    // an error here returns before `stmt.Reset()`, so the long
                    // data and the open cursor survive it.
                    let execute_packet = match split_prepared_statement_execute(
                        &bytes,
                        parameter_count,
                        statement.parameter_types.as_deref(),
                    ) {
                        Ok(packet) => packet,
                        Err(error) => {
                            write_query_error(output, &MysqlError::from(&error), protocol_41)?;
                            return Ok(None);
                        }
                    };
                    if let PreparedParameterTypes::New(types) = execute_packet.parameter_types() {
                        statement.parameter_types = Some(types.clone());
                    }
                    // Go reads `stmt.BoundParams()` into `parseBinaryParams` and
                    // then calls `stmt.Reset()` unconditionally -- on the decode
                    // error path too (`pkg/server/conn_stmt.go:212-217`), so a
                    // rejected execute still consumes the long data.
                    let long_data_error = if statement.bound_params_mem_quota_exceeded {
                        Some(MysqlError::from(
                            tidb_sqlkiller::memory_exceed_for_query(engine.connection_id()),
                        ))
                    } else if statement.bound_params_too_large || {
                        // The session's limit may be lower than when the data came.
                        let limit = engine.max_allowed_packet().unwrap_or(DEFAULT_MAX_ALLOWED_PACKET);
                        statement.bound_params.iter().flatten().any(|bound| bound.len() > limit)
                    } {
                        Some(tidb_terror::MysqlError::from_terror(
                                &tidb_server_err::servererr_errors::ERR_NET_PACKET_TOO_LARGE
                                    .gen_with_stack_by_args(&[]),
                            ))
                    } else {
                        None
                    };
                    let bound_params = if statement.bound_params.iter().any(Option::is_some) {
                        let bounds = statement.bound_params.iter_mut().map(Option::take).collect();
                        statement.clear_bound_params(engine);
                        bounds
                    } else {
                        if statement.bound_params_mem_quota_exceeded
                            || statement.bound_params_too_large
                        {
                            statement.clear_bound_params(engine);
                        }
                        Vec::new()
                    };
                    // Go calls `stmt.Reset()` after parsing every execute packet,
                    // successful or not. The retained cursor therefore closes
                    // before a replacement execution starts, and a malformed
                    // replacement cannot leave the old cursor fetchable.
                    drop(statement.cursor.take());
                    if let Some(error) = long_data_error {
                        write_query_error(output, &error, protocol_41)?;
                        return Ok(None);
                    }
                    let input_charset = engine.input_charset();
                    let execute = match execute_packet
                        .decode_with_owned_bound_params(bound_params, input_charset.as_ref())
                    {
                        Ok(execute) => execute,
                        Err(error) => {
                            let answer = MysqlError::from(&error);
                            // Go `ExecBinaryParam` runs inside the statement,
                            // whose error a later OK packet still counts.
                            if error == crate::prepared_statement::PreparedStatementError::MalformPacket {
                                engine.record_parse_failure(&answer);
                            }
                            write_query_error(output, &answer, protocol_41)?;
                            return Ok(None);
                        }
                    };
                    let values = execute.values;
                    let general = prepared_statement.as_ref();
                    if events.extensions.has_stmt_event_listeners() {
                        *pending_extension = Some((
                            general.sql().to_string(),
                            general.template().cloned(),
                            Some((general.clone(), values.clone())),
                        ));
                    }

                    if let Some(ast) = general.prepared_ast() {
                        if let Err(error) = prepared.session_states_handler(engine, ast.statement())
                        {
                            *pending_extension = None;
                            engine.on_extension_stmt_end(
                                false,
                                general.sql(),
                                general.template(),
                                Some((general, &values)),
                                Some(&error.error_string()),
                            );
                            write_query_error(output, &error, protocol_41)?;
                            return Ok(None);
                        }
                    }
                    // Go `executePreparedStmtAndWriteResult`: the execute runs
                    // with the liveness probe when its prepared statement
                    // would on the text protocol.
                    let _connection_alive = general
                        .template()
                        .filter(|stmt| engine.should_install_connection_alive(stmt))
                        .and_then(|_| set_sql_killer_connection_alive(engine, &connection_alive));
                    // Go `executePlanCacheStmt`: an execute that failed
                    // before any of its rows reached the client is re-run
                    // once when its transaction answers
                    // `StmtActionRetryReady`, or with TiFlash deleted from
                    // the read engines after a TiFlash server timeout; the
                    // fallback's timeout is appended after the re-run.
                    let mut retried = false;
                    let mut was_retrying = None;
                    let mut fallback_error = None;
                    let mut extension_error = None;
                    'attempt: loop {
                    // The attempt's error, answered once the transaction
                    // has classified it, and whether a re-run may answer
                    // instead (Go `stmtRetrySafe`; a cursor or a written row
                    // makes the attempt unsafe).
                    let mut unanswered: Option<(MysqlError, bool)> = None;
                    let mut answer_sequence = 1;
                    // Go's read-only cursor: the execute materializes the
                    // rows, holds them on the statement, and answers with
                    // only the column definitions plus an EOF whose
                    // status advertises the open cursor; the rows travel
                    // later through COM_STMT_FETCH.
                    if execute.cursor_flags & crate::prepared_statement::CURSOR_TYPE_READ_ONLY != 0 {
                        let mut write_outcome = None;
                        // Go `executeWithCursor`: under
                        // `vars.EnableLazyCursorFetch` the result set is
                        // first offered to `executeWithLazyCursor`.
                        let enable_lazy_cursor_fetch = engine.enable_lazy_cursor_fetch();
                        let mut detached = None;
                        match engine.execute_general(general, &values) {
                            Ok(GeneralExecuteOutcome::Rows(mut result)) => {
                                let attempt = if enable_lazy_cursor_fetch {
                                    result.try_detach()
                                } else {
                                    TryDetach::NotDetached
                                };
                                match attempt {
                                    // Go `WrapWithLazyCursor(drs,
                                    // vars.InitChunkSize, vars.MaxChunkSize)`;
                                    // the column info is written once the
                                    // session borrow has ended, below.
                                    TryDetach::Detached(source) => {
                                        let sizes = result.take_cursor_materialization().map_or(
                                            (
                                                tidb_vardef::defaults::DEF_INIT_CHUNK_SIZE as usize,
                                                tidb_vardef::defaults::DEF_MAX_CHUNK_SIZE as usize,
                                            ),
                                            |authority| {
                                                (authority.init_chunk_size, authority.max_chunk_size)
                                            },
                                        );
                                        drop(result);
                                        detached = Some(Ok((source, sizes)));
                                    }
                                    // Go `(true, err)`: the result set is
                                    // dirty, and the error is the answer.
                                    TryDetach::Failed(error) => {
                                        drop(result);
                                        detached = Some(Err(error));
                                    }
                                    // Go `avoidEagerCursorFetch`: the eager
                                    // cursor is refused.
                                    TryDetach::NotDetached
                                        if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/server/avoidEagerCursorFetch")
                                            .is_some() =>
                                    {
                                        drop(result);
                                        detached = Some(Err(MysqlError::unknown("failpoint avoids eager cursor fetch")));
                                    }
                                    // Go `(false, nil)`: the same result set
                                    // takes the eager cursor.
                                    TryDetach::NotDetached => match open_prepared_cursor(
                                        &mut result,
                                        output,
                                        framing,
                                        result_encoder,
                                    ) {
                                        Ok(cursor) => {
                                            drop(result);
                                            drop(prepared.open_cursor(statement_id, cursor));
                                            *queries += 1;
                                            commands.stmt_execute_successes += 1;
                                        }
                                        Err(PreparedCursorOpenError::Query(error)) => {
                                            drop(result);
                                            unanswered = Some((error, false));
                                        }
                                        Err(PreparedCursorOpenError::Transport(error)) => {
                                            return Err(error);
                                        }
                                    },
                                }
                            }
                            // Go clears the cursor bit when the statement
                            // produced no result set and answers a plain
                            // OK. The answer is written after the match
                            // because its warning count is read off the
                            // session, whose borrow the result arm holds
                            // for as long as the match scrutinee lives.
                            Ok(GeneralExecuteOutcome::Write(outcome)) => {
                                write_outcome = Some(outcome);
                            }
                            // Go: an execute error is `stmtRetrySafe`
                            // even under a cursor.
                            Err(error) => unanswered = Some((error, true)),
                        }
                        match detached {
                            Some(Ok((source, sizes))) => match open_lazy_cursor(
                                source,
                                sizes,
                                engine.wire_status(),
                                engine.warning_count(),
                                output,
                                framing,
                                result_encoder,
                            ) {
                                Ok(cursor) => {
                                    drop(prepared.open_cursor(statement_id, cursor));
                                    *queries += 1;
                                    commands.stmt_execute_successes += 1;
                                }
                                Err(PreparedCursorOpenError::Query(error)) => {
                                    unanswered = Some((error, false));
                                }
                                Err(PreparedCursorOpenError::Transport(error)) => {
                                    return Err(error);
                                }
                            },
                                Some(Err(error)) => {
                                    unanswered = Some((error, false));
                                }
                            None => {}
                        }
                        if let Some(outcome) = write_outcome {
                            let info = engine.statement_info();
                            write_affected_rows_ok_with_info(
                                output,
                                1,
                                outcome.affected_rows,
                                outcome.last_insert_id,
                                engine.wire_status(),
                                engine.warning_count(),
                                protocol_41,
                                &info,
                            )?;
                            *queries += 1;
                            commands.stmt_execute_successes += 1;
                        }
                    } else {
                    let mut write_outcome = None;
                    match engine.execute_general(general, &values) {
                        Ok(GeneralExecuteOutcome::Rows(mut result)) => {
                            let (write_result, next_sequence) = {
                                let statement_options = framing.result_set_with_output(
                                    result.wire_status(),
                                    result.warning_count(),
                                    result.affected_rows(),
                                    result.last_insert_id(),
                                    result.info().to_vec(),
                                    result_encoder,
                                );
                                let mut sink = TcpResultSetSink::new(output, 1);
                                let written = write_result_set(
                                    result.source(),
                                    &mut sink,
                                    statement_options,
                                    true,
                                );
                                (written, sink.next_sequence())
                            };
                            match write_result {
                                Ok(_) => {
                                    *queries += 1;
                                    commands.stmt_execute_successes += 1;
                                }
                                // An error after rows reached the client
                                // is answered in place of the final EOF,
                                // but never retried.
                                Err(error) => {
                                    answer_sequence = next_sequence;
                                    unanswered = Some((
                                        error.cause,
                                        error.retryable,
                                    ));
                                }
                            }
                        }
                        // Answered after the match: see the cursor arm
                        // above for why the session cannot be read while
                        // the scrutinee is alive.
                        Ok(GeneralExecuteOutcome::Write(outcome)) => {
                            write_outcome = Some(outcome);
                        }
                        Err(error) => unanswered = Some((error, true)),
                    }
                    if let Some(outcome) = write_outcome {
                        let info = engine.statement_info();
                        write_affected_rows_ok_with_info(
                            output,
                            1,
                            outcome.affected_rows,
                            outcome.last_insert_id,
                            engine.wire_status(),
                            engine.warning_count(),
                            protocol_41,
                            &info,
                        )?;
                        *queries += 1;
                        commands.stmt_execute_successes += 1;
                    }
                    }
                    if let Some((error, safe)) = unanswered {
                        let error = match stmt_retry_after_error(engine, error, safe, retried) {
                            StmtRetry::Retry => {
                                retried = true;
                                begin_stmt_retry(engine, &mut was_retrying);
                                continue 'attempt;
                            }
                            StmtRetry::TiFlashFallback(error) => {
                                retried = true;
                                engine.set_tiflash_fallback(true);
                                fallback_error = Some(error);
                                continue 'attempt;
                            }
                            StmtRetry::Answer(error) => error,
                        };
                        extension_error = Some(error.error_string());
                        write_query_error_at(output, answer_sequence, &error, protocol_41)?;
                    }
                    break 'attempt;
                    }
                    // Go appends the timeout before its deferred restore of
                    // TiFlash.
                    if let Some(error) = &fallback_error {
                        engine.append_statement_error(error);
                    }
                    end_stmt_retry(engine, &mut was_retrying);
                    record_client_warnings(&*output, &*engine);
                    *pending_extension = None;
                    engine.on_extension_stmt_end(
                        true,
                        general.sql(),
                        general.template(),
                        Some((general, &values)),
                        extension_error.as_deref(),
                    );
                    engine.finish_execute_stmt(execute_started.elapsed());
                

        Ok(None)
    }

    #[cold]
    #[inline(never)]
    fn handle_other_command(
        &mut self,
        command: Command,
    ) -> Result<Option<ConnectionReport>, MysqlConnectionError> {
        let prepared = &mut *self.prepared;
        let engine = &mut *self.engine;
        let reader = &mut *self.reader;
        let output = &mut *self.output;
        let connection_id = self.connection_id;
        let commands = &mut *self.commands;
        let capabilities = &mut *self.capabilities;
        let protocol_41 = self.protocol_41;
        let framing = self.framing;
        let result_encoder = self.result_encoder;
        let conn_info = &mut *self.conn_info;
        let events = &mut *self.events;
        let reset_session = self.reset_session;
        let change_user = self.change_user;
        let queries = &mut *self.queries;
        let pending_extension = &mut *self.pending_extension;
        match command {
                Command::Quit => {
                    log_connection_event(&*engine, connection_id, &conn_info.peer, conn_info.tls_state.as_ref(), "logout");
                    return Ok(Some(ConnectionReport {
                        connection_id,
                        queries: *queries,
                        commands: *commands,
                        exit: ConnectionExit::Quit,
                    }));
                }
                // Go `clientConn.writeStats`: a RAW payload, not an OK packet --
                // `mysqladmin status` prints the line verbatim. Every counter but
                // uptime is the literal zero Go sends; it does not track them
                // either, so inventing numbers here would report a fiction the
                // server cannot back.
                Command::Statistics => {
                    let uptime = tidb_goruntime::time::unix_now()
                        .saturating_sub(crate::real_tikv_node::server_start_unix_timestamp())
                        .max(0);
                    let line = format!(
                        "Uptime: {uptime}  Threads: 0  Questions: 0  Slow queries: 0  \
                     Opens: 0  Flush tables: 0  Open tables: 0  \
                     Queries per second avg: 0.000"
                    );
                    crate::connection_writers::write_payload(output, 1, line.as_bytes())?;
                }
                Command::Refresh(data) => {
                    // Go `handleRefresh` (`pkg/server/conn.go:2875-2882`) treats
                    // refresh targets other than 0x01 as no-ops.  `0x01` first
                    // runs `FLUSH PRIVILEGES` through the ordinary SQL path,
                    // which writes one OK, and then writes the command's own OK
                    // as well.  Keep both packets: clients expect the second
                    // response and consume it before sending their next command.
                    let Some(subcommand) = data.first().copied() else {
                        write_malformed_packet(output, protocol_41)?;
                        return Ok(None);
                    };
                    let mut next_sequence = 1;
                    if subcommand == 0x01 {
                        const FLUSH_PRIVILEGES: &str = "FLUSH PRIVILEGES";
                        let executed = engine.parse_statement(FLUSH_PRIVILEGES).and_then(|stmt| {
                            engine
                                .execute_stmt(FLUSH_PRIVILEGES, &stmt)
                                .map(|result| drop(result))
                        });
                        if let Err(error) = executed {
                            write_query_error(output, &error, protocol_41)?;
                            record_client_warnings(&*output, &*engine);
                            return Ok(None);
                        }
                        write_affected_rows_ok_with_info(
                            output,
                            1,
                            engine.affected_rows(),
                            engine.last_insert_id(),
                            engine.wire_status(),
                            engine.warning_count(),
                            protocol_41,
                            &engine.statement_info(),
                        )?;
                        record_client_warnings(&*output, &*engine);
                        *queries += 1;
                        next_sequence = 2;
                    }
                    write_ok(
                        output,
                        next_sequence,
                        &*engine,
                        protocol_41,
                    )?;
                    record_client_warnings(&*output, &*engine);
                }
                Command::Ping => {
                    if self.client_registration.is_some_and(crate::sql_node::ActiveSocketRegistration::is_shutting_down) {
                        let error = tidb_terror::MysqlError::from_terror(
                            &tidb_server_err::servererr_errors::ERR_SERVER_SHUTDOWN.gen_with_stack_by_args(&[]),
                        );
                        write_query_error(output, &error, protocol_41)?;
                    } else {
                        write_ok(output, 1, &*engine, protocol_41)?;
                    }
                }

                Command::StmtPrepare(bytes) => {
                    commands.stmt_prepare_commands += 1;
                    let input_charset = engine.input_charset();
                    let sql = decode_client_sql(&bytes, input_charset.as_ref());
                    let sql = sql.as_str();
                    // Transaction control is claimed before any planner sees the
                    // statement, because a prepared `BEGIN` is a `BEGIN`: its
                    // meaning is the connection's transaction, not a plan. Left to
                    // the general path it would be *executed* by the prepare-time
                    // column probe and then executed again at EXECUTE, and neither
                    // run would reach `control_transaction` -- so the connection's
                    // transaction never opens and every statement of the
                    // transaction reads as an autocommit statement -- a point get
                    // among them at `MaxUint64`, seeing whatever is committed at
                    // the instant it runs rather than the transaction's snapshot.
                    // The predicate
                    // is the same one the text arm routes on, so a statement takes
                    // the same route whichever protocol carried it.
                    let statement = match engine.prepare_general(sql) {
                        Ok(statement) => statement,
                        Err(error) => {
                            write_query_error(output, &error, protocol_41)?;
                            return Ok(None);
                        }
                    };
                    let database = engine
                        .migration_session()
                        .map(|session| {
                            prepared.next_id = Some(session.allocate_prepared_statement_id());
                            session.current_database().to_owned()
                        })
                        .unwrap_or_default();
                    let result_columns = crate::column_convert::convert_column_infos(statement.result_fields().to_vec());
                    let parameter_count = statement.parameter_count();
                    let statement_id = match prepared.insert(statement) {
                        Ok(statement_id) => statement_id,
                        Err(message) => {
                            write_query_error(output, &MysqlError::unknown(message), protocol_41)?;
                            return Ok(None);
                        }
                    };
                    prepared
                        .statements
                        .get_mut(&statement_id)
                        .expect("just inserted")
                        .database = database;
                    let parameter_columns = vec![prepared_parameter_column(); parameter_count];
                    // Go `conn_stmt.go:111`/`:129` frames the prepare metadata
                    // with `cc.writeEOF(ctx, cc.ctx.Status())` -- the live word,
                    // like every other EOF.
                    let packets = match encode_prepared_statement_prepare_response(
                        statement_id,
                        &parameter_columns,
                        &result_columns,
                        framing.result_set(engine.wire_status(), 0, result_encoder),
                    ) {
                        Ok(packets) => packets,
                        Err(error) => {
                            drop(prepared.remove(statement_id, engine));
                            write_query_error(output, &MysqlError::from(&error), protocol_41)?;
                            return Ok(None);
                        }
                    };
                    let mut sink = TcpResultSetSink::new(output, 1);
                    for packet in packets {
                        sink.write_payload(&packet)
                            .map_err(|error| MysqlConnectionError::PartialResult(error.message))?;
                    }
                    sink.flush()
                        .map_err(|error| MysqlConnectionError::PartialResult(error.message))?;
                    commands.stmt_prepare_successes += 1;
                }

                Command::StmtSendLongData(bytes) => {
                    commands.stmt_send_long_data_commands += 1;
                    // Go's `handleStmtSendLongData` returns nil on success, and a
                    // nil return from `clientConn.dispatch` writes NO packet at
                    // all (`pkg/server/conn.go:1578-1579`): the client is not
                    // reading, so any reply here would be consumed as the answer
                    // to the NEXT command. Its error returns, by contrast, DO
                    // reach the wire -- `dispatch`'s caller ends the failed
                    // command with `cc.writeError(ctx, err)`
                    // (`pkg/server/conn.go:1338`) -- so the two error shapes below
                    // are packets exactly as they are in Go.
                    match decode_prepared_statement_send_long_data(&bytes) {
                        Ok(long_data) => {
                            let statement_id = long_data.statement_id;
                            match prepared.append_param(
                                statement_id,
                                usize::from(long_data.parameter_id),
                                &long_data.chunk,
                                engine,
                            ) {
                                Ok(()) => {}
                                Err(AppendParamError::UnknownStatement) => {
                                    write_unknown_statement(
                                        output,
                                        statement_id,
                                        "stmt_send_longdata",
                                        protocol_41,
                                    )?;
                                }
                                // Go `AppendParam`'s own
                                // `ErrWrongArguments("stmt_send_longdata")`.
                                Err(AppendParamError::ParameterOutOfRange) => {
                                    let error = tidb_mysql::errors::SqlError::new(
                                        tidb_errno::errcode::ErrWrongArguments,
                                        &["stmt_send_longdata".into()],
                                    );
                                    write_query_error(output, &plain_mysql_error(&error), protocol_41)?;
                                }
                            }
                        }
                        Err(_) => write_malformed_packet(output, protocol_41)?,
                    }
                }
                Command::StmtClose(bytes) => {
                    commands.stmt_close_commands += 1;
                    if let Ok(statement_id) = decode_prepared_statement_close(&bytes) {
                        drop(prepared.remove(statement_id, engine));
                    }
                }
                Command::StmtReset(bytes) => {
                    commands.stmt_reset_commands += 1;
                    match decode_prepared_statement_close(&bytes) {
                        // The payload is the same four-byte statement id the
                        // close command carries.
                        Ok(statement_id) => match prepared.reset(statement_id, engine) {
                            Ok(cursor) => {
                                drop(cursor);
                                // COM_STMT_RESET runs no statement: Go's
                                // `writeOK` repeats the last one's answer.
                                write_ok(output, 1, &*engine, protocol_41)?;
                            }
                            Err(()) => write_unknown_statement(
                                output,
                                statement_id,
                                "stmt_reset",
                                protocol_41,
                            )?,
                        },
                        Err(_) => write_malformed_packet(output, protocol_41)?,
                    }
                }
                Command::StmtFetch(bytes) => {
                    commands.stmt_fetch_commands += 1;
                    if let Some(session) = engine.migration_session() {
                        session.reset_context_to_fetch();
                    }
                    let (statement_id, fetch_size) = match decode_prepared_statement_fetch(&bytes) {
                        Ok(decoded) => decoded,
                        Err(_error) => {
                            write_malformed_packet(output, protocol_41)?;
                            return Ok(None);
                        }
                    };
                    let Some(statement) = prepared.get(statement_id).map(|entry| Arc::clone(&entry.statement)) else {
                        write_unknown_statement(output, statement_id, "stmt_fetch", protocol_41)?;
                        return Ok(None);
                    };
                    let Some(mut cursor) = prepared.take_cursor(statement_id) else {
                        let error = tidb_mysql::errors::SqlError::new(tidb_errno::errcode::ErrSpCursorNotOpen, &[]);
                        write_query_error(output, &plain_mysql_error(&error), protocol_41)?;
                        return Ok(None);
                    };
                    let _process_statement =
                        engine.migration_session().and_then(|session| session.enter_fetched_statement(&statement));
                    // Go sends up to fetch_size binary rows and an EOF; when the
                    // iterator is exhausted the EOF drops the cursor bit, sets
                    // ServerStatusLastRowSend, and the statement resets.
                    let status = engine.wire_status();
                    match cursor.write_fetch(
                        output,
                        fetch_size,
                        // Go clears the statement warning buffer before FETCH,
                        // then writes the live transaction status.
                        framing.result_set(
                            status.with(SERVER_STATUS_CURSOR_EXISTS),
                            0,
                            result_encoder,
                        ),
                        framing.result_set(
                            status
                                .with(SERVER_STATUS_LAST_ROW_SEND)
                                .without(SERVER_STATUS_CURSOR_EXISTS),
                            0,
                            result_encoder,
                        ),
                    ) {
                        Ok(exhausted) => {
                            if !exhausted {
                                drop(prepared.open_cursor(statement_id, cursor));
                            }
                            commands.stmt_fetch_successes += 1;
                        }
                        Err(CursorFetchError::Execution { error, sequence }) => {
                            write_query_error_at(output, sequence, &error, protocol_41)?;
                        }
                        Err(CursorFetchError::Transport(error)) => return Err(error),
                    }
                }
                // The `mysql` client implements `USE db` as COM_INIT_DB, not as a
                // query, so this is the command an interactive `USE` arrives on.
                Command::InitDb(name) => {
                    let name = String::from_utf8_lossy(&name).into_owned();
                    let result = engine.select_database(&name);
                    if result.is_ok() {
                        conn_info.db.clone_from(&name);
                    }
                    let sql = format!("use `{name}`");
                    let node = Stmt::Session(tidb_ast::NodeBox::new(tidb_ast::SessionStmt::Use(
                        name.clone(),
                    )));
                    *pending_extension = None;
                    engine.on_extension_stmt_end(
                        false,
                        &sql,
                        Some(&node),
                        None,
                        result.as_ref().err().map(|e| e.error_string()).as_deref(),
                    );
                    match result {
                        Ok(()) => write_ok(
                            output,
                            1,
                            &*engine,
                            protocol_41,
                        )?,
                        Err(error) => write_query_error(output, &error, protocol_41)?,
                    }
                }
                Command::SetOption(data) => {
                    // Go `handleSetOption` (conn_stmt.go:651-672): the two-byte
                    // option word toggles CLIENT_MULTI_STATEMENTS (0 = on, 1 =
                    // off) and the reply is an EOF packet carrying the live
                    // status. JDBC sends this during connection
                    // setup with `allowMultiQueries=true`; answering ERR there
                    // fails the whole connection.
                    if data.len() < 2 {
                        write_malformed_packet(output, protocol_41)?;
                        return Ok(None);
                    }
                    match u16::from_le_bytes([data[0], data[1]]) {
                        0 => *capabilities |= CLIENT_MULTI_STATEMENTS,
                        1 => *capabilities &= !CLIENT_MULTI_STATEMENTS,
                        _ => {
                            write_malformed_packet(output, protocol_41)?;
                            return Ok(None);
                        }
                    }
                    write_eof_or_ok(
                        output,
                        1,
                        &framing.result_set(
                            engine.wire_status(),
                            engine.warning_count(),
                            result_encoder,
                        ),
                    )?;
                }
                Command::ResetConnection => match reset_session(engine, prepared, &conn_info.db) {
                    Ok(()) => {
                        let mut info = events.info.connection_info.clone();
                        info.db.clone_from(&conn_info.db);
                        engine.set_extensions(events.extensions.clone(), info);
                        if let Some(info) = engine.extension_connection_event_info() {
                            events.info = info;
                        }
                        events.emit(tidb_extension::ConnEventTp::Reset);
                        write_ok(
                            output,
                            1,
                            &*engine,
                            protocol_41,
                        )?;
                    }
                    Err(error) => write_query_error(output, &error, protocol_41)?,
                },
                Command::ChangeUser(data) => {
                    if let Some((user, db)) = change_user(engine, reader, output, &data, events)? {
                        *prepared = PreparedStatementRegistry::default();
                        conn_info.user = user;
                        conn_info.db = db;
                    }
                }
                Command::FieldList(data) => handle_field_list(engine, output, &data, framing, result_encoder, protocol_41)?,
                Command::Shutdown => {
                    // Go redirects COM_SHUTDOWN to `handleQuery("SHUTDOWN")`,
                    // whose own OK precedes the command's.
                    const SHUTDOWN: &str = "SHUTDOWN";
                    let executed = engine
                        .parse_statement(SHUTDOWN)
                        .and_then(|stmt| engine.execute_stmt(SHUTDOWN, &stmt).map(drop));
                    if let Err(error) = executed {
                        write_query_error(output, &error, protocol_41)?;
                        return Ok(None);
                    }
                    write_ok(output, 1, &*engine, protocol_41)?;
                    *queries += 1;
                    write_ok(output, 2, &*engine, protocol_41)?;
                }
                Command::Unknown { code, .. } => {
                    // Go's default dispatch arm answers a genuinely unknown
                    // command with generic 1105/HY000 and the command byte in the
                    // message.  1047/08S01 belongs only to a known command that
                    // this node refuses, not to an unowned command byte.
                    let error = unknown_command_error(code);
                    write_query_error(output, &error, protocol_41)?;
                }

            Command::Query(_) | Command::StmtExecute(_) => unreachable!(),
        }
        Ok(None)
    }
}


#[cfg(test)]
mod client_error_recording_output_tests {
    use std::io::{IoSlice, Write};

    use super::ClientErrorRecordingOutput;

    /// Records each transport write as the packet writer's frame layer sees it.
    #[derive(Default)]
    struct RecordingSink {
        writes: Vec<Vec<u8>>,
    }

    impl Write for RecordingSink {
        fn write(&mut self, buffer: &[u8]) -> std::io::Result<usize> {
            self.writes.push(buffer.to_vec());
            Ok(buffer.len())
        }

        fn write_vectored(&mut self, buffers: &[IoSlice<'_>]) -> std::io::Result<usize> {
            self.writes.push(
                buffers
                    .iter()
                    .flat_map(|buffer| buffer.iter().copied())
                    .collect(),
            );
            Ok(buffers.iter().map(|buffer| buffer.len()).sum())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    /// The packet writer hands a frame down as one vectored write of header
    /// plus payload; the wrapper must keep it one transport write, as Go's
    /// `PacketIO` flushes a response as one write. The default
    /// `write_vectored` would forward only the first slice, splitting every
    /// response into two TLS records and two syscalls.
    #[test]
    fn a_vectored_frame_write_reaches_the_transport_as_one_write() {
        let mut output = ClientErrorRecordingOutput::new(
            RecordingSink::default(),
            "root".to_owned(),
            "localhost".to_owned(),
        );
        let header = [7u8, 0, 0, 1];
        let payload = b"\x00\x00\x00\x02\x00\x00\x00";

        let written = output
            .write_vectored(&[IoSlice::new(&header), IoSlice::new(payload)])
            .expect("the sink accepts the frame");

        assert_eq!(written, header.len() + payload.len());
        assert_eq!(
            output.inner.writes,
            vec![[header.as_slice(), payload.as_slice()].concat()],
            "header and payload must leave as one transport write"
        );
    }
}


#[cfg(test)]
mod undetermined_tests {
    use tidb_terror::MysqlError;
    use tidb_terror::ERR_RESULT_UNDETERMINED;

    /// Go `pkg/server/conn.go:1288-1291` returns from the command loop for an
    /// undetermined result, writing no ERR packet: the client must not be able
    /// to read the failure as a verdict and retry a commit that may have
    /// landed.
    #[test]
    fn an_undetermined_result_is_never_answered_with_an_err_packet() {
        let undetermined = MysqlError::result_undetermined();
        assert!(undetermined.is_result_undetermined());
        assert_eq!(undetermined.message, ERR_RESULT_UNDETERMINED.message());

        // Every ordinary failure still gets its ERR packet; only this one does
        // not, and the refusal lives in the single shared writer so no answer
        // path can forget it.
        let ordinary = MysqlError::unknown("configured write did not commit: RolledBack");
        assert!(!ordinary.is_result_undetermined());
        let same_code_different_text = MysqlError::unknown("execution result undetermine");
        assert!(!same_code_different_text.is_result_undetermined());
        let different_code = MysqlError::new(1062, *b"23000", ERR_RESULT_UNDETERMINED.message());
        assert!(!different_code.is_result_undetermined());
    }
}

#[cfg(test)]
mod decode_client_sql_tests {
    use super::decode_client_sql;

    #[test]
    fn noop_client_charsets_carry_the_raw_bytes() {
        // Go scans COM_QUERY bytes raw for latin1, binary, utf8mb4, and any
        // name `FindEncoding` maps to binary: UTF-8 sent by a terminal under
        // a latin1 connection stays UTF-8 (no double encoding), and a byte
        // that is not UTF-8 survives as its escape for the parser.
        for charset in [
            "latin1",
            "binary",
            "utf8mb4",
            "utf8",
            "ascii",
            "not-a-charset",
        ] {
            assert_eq!(
                decode_client_sql("SELECT HEX('└─é')".as_bytes(), charset),
                "SELECT HEX('└─é')",
                "{charset}"
            );
            let sql = decode_client_sql(b"SELECT 'h\xe9llo'", charset);
            assert_eq!(
                tidb_hack::raw_bytes::str_to_bytes(&sql).as_ref(),
                b"SELECT 'h\xe9llo'",
                "{charset}"
            );
        }
    }

    #[test]
    fn multibyte_clients_carry_every_non_ascii_byte_as_an_escape() {
        // Go scans a gbk/gb18030 client's raw bytes too; the parser decodes
        // literals and identifiers (and refuses an invalid group with 1300).
        // 0xD6 0xD0 (GBK U+4E2D) happens to be valid UTF-8; it is escaped.
        for charset in ["gbk", "gb18030"] {
            let bytes = b"SELECT '\xd6\xd0\x81\x20'";
            let sql = decode_client_sql(bytes, charset);
            assert_eq!(sql.chars().count(), bytes.len(), "{charset}");
            assert_eq!(tidb_hack::raw_bytes::str_to_bytes(&sql).as_ref(), bytes);
        }
    }
}

#[cfg(test)]
mod unknown_command_tests {
    use super::unknown_command_error;

    #[test]
    fn unknown_command_keeps_go_generic_error_identity() {
        // Go's `default` dispatch (`pkg/server/conn.go:1592-1593`) formats
        // the raw command byte as decimal and uses `mysql.ErrUnknown`.
        let error = unknown_command_error(0xfa);
        assert_eq!(error.code, 1105);
        assert_eq!(error.state, *b"HY000");
        assert_eq!(error.message, "ERROR 1105 (HY000): command 250 not supported now");
    }
}

#[cfg(test)]
mod capability_tests {
    use super::{CLIENT_TRANSACTIONS, SERVER_CAPABILITIES};

    #[test]
    fn server_advertises_go_transaction_capability() {
        // Go's `defaultCapability` includes ClientTransactions, so a client
        // must be able to negotiate transaction-aware status and commands.
        assert_ne!(SERVER_CAPABILITIES & CLIENT_TRANSACTIONS, 0);
    }
}

#[cfg(test)]
mod dispatch_failure_log_tests {
    use super::*;
    use std::sync::Arc;

    struct NoSession;

    impl QuerySession for NoSession {
        fn parse_statement(&mut self, sql: &str) -> Result<tidb_ast::Stmt, MysqlError> {
            // A fixture session takes any command text; one that is not SQL
        // stands as a plain statement.
        Ok(tidb_parser::parse(sql)
            .unwrap_or_else(|_| tidb_parser::parse("SELECT 1").expect("a statement")))
        }

        fn execute_stmt<'a>(
            &'a mut self,
            _sql: &str,
            _stmt: &tidb_ast::Stmt,
        ) -> Result<Option<QueryResult<'a>>, MysqlError> {
            panic!("the log reads no statement")
        }
    }

    /// A session-less engine with Go's `SessionVars.SQLCPUUsages`.
    struct CpuSession(Arc<tidb_ppcpuusage::SqlCpuUsages>);

    impl QuerySession for CpuSession {
        fn sql_cpu_usages(&self) -> Option<Arc<tidb_ppcpuusage::SqlCpuUsages>> {
            Some(Arc::clone(&self.0))
        }

        fn parse_statement(&mut self, sql: &str) -> Result<tidb_ast::Stmt, MysqlError> {
            NoSession.parse_statement(sql)
        }

        fn execute_stmt<'a>(
            &'a mut self,
            _sql: &str,
            _stmt: &tidb_ast::Stmt,
        ) -> Result<Option<QueryResult<'a>>, MysqlError> {
            panic!("the labels read no statement")
        }
    }

    /// Go `clientConn.dispatch`: with Top SQL on, each command numbers a new
    /// statement in `SQLCPUUsages` and labels the thread `{connID}_{sqlID}`;
    /// the thread's own labels come back when the command ends.
    #[test]
    fn dispatch_labels_the_command_with_its_connection_and_statement() {
        let usages = Arc::new(tidb_ppcpuusage::SqlCpuUsages::default());
        let mut engine = CpuSession(Arc::clone(&usages));
        let registry = PreparedStatementRegistry::default();
        let payload = [tidb_mysql::consts::ComPing];
        tidb_topsql_state::disable_top_sql();
        assert_eq!(attach_dispatch_labels(&mut engine, 7, &payload, &registry), None);
        assert_eq!(tidb_cpuprofile::labels::goroutine_labels(), None);

        tidb_topsql_state::enable_top_sql();
        let raw = attach_dispatch_labels(&mut engine, 7, &payload, &registry);
        assert_eq!(raw, Some(None));
        assert_eq!(tidb_cpuprofile::labels::goroutine_labels().unwrap()["sql_global_uid"], "7_1");
        let raw = attach_dispatch_labels(&mut engine, 7, &payload, &registry);
        assert_eq!(tidb_cpuprofile::labels::goroutine_labels().unwrap()["sql_global_uid"], "7_2");
        tidb_topsql_state::disable_top_sql();
        assert_eq!(usages.alloc_new_sql_id(), 3);
        tidb_cpuprofile::labels::set_goroutine_labels(raw.unwrap());
        assert_eq!(tidb_cpuprofile::labels::goroutine_labels().unwrap()["sql_global_uid"], "7_1");
    }

    fn conn_info() -> ConnInfo {
        ConnInfo {
            addr: "127.0.0.1:50000".to_owned(),
            peer: PeerAddress::Tcp("127.0.0.1:50000".parse().unwrap()),
            tls_state: None,
            collation: 45,
            user: "root".to_owned(),
            db: String::new(),
        }
    }

    /// Go `TestConnectionEventLogFields`.
    #[test]
    fn test_connection_event_log_fields() {
        let sink = Arc::new(tidb_log::MemorySink::default());
        let config = tidb_log::Config {
            level: "info".into(),
            disable_timestamp: true,
            ..tidb_log::Config::default()
        };
        let (logger, _) = tidb_log::init_test_logger(sink.clone(), &config).unwrap();
        let restore = tidb_log::replace_globals(logger);
        let previous = tidb_vardef::ENABLE_CONNECTION_EVENT_LOG.swap(true, std::sync::atomic::Ordering::SeqCst);
        let tcp = PeerAddress::Tcp("127.0.0.1:50000".parse().unwrap());
        let tls = |version, cipher_suite| {
            Some(tidb_variable::vars::TlsConnectionState { version, cipher_suite, ..Default::default() })
        };
        for (name, peer, tls_state, conn_type, tls_version, cipher_suite) in [
            ("tcp", tcp, None, "TCP", "", ""),
            ("unix socket", PeerAddress::Unix, None, "UnixSocket", "", ""),
            // In Starter mode the gateway forwards its TLS state over a Unix socket.
            (
                "unix socket with forwarded tls",
                PeerAddress::Unix,
                tls(0x0304, 0x1302),
                "UnixSocket",
                "TLSv1.3",
                "TLS_AES_256_GCM_SHA384",
            ),
            ("tls 1.3", tcp, tls(0x0304, 0x1301), "SSL/TLS", "TLSv1.3", "TLS_AES_128_GCM_SHA256"),
            ("tls 1.2", tcp, tls(0x0303, 0xc030), "SSL/TLS", "TLSv1.2", "ECDHE-RSA-AES256-GCM-SHA384"),
        ] {
            log_connection_event(&NoSession, 1, &peer, tls_state.as_ref(), "login_success");
            let line = sink.last_line().expect("one event");
            for (field, value) in [
                ("event", "login_success"),
                ("connectionType", conn_type),
                ("tlsVersion", tls_version),
                ("cipherSuite", cipher_suite),
            ] {
                assert!(line.contains(&format!("[{field}={value}]")), "{name}: {field}: {line}");
            }
        }
        tidb_vardef::ENABLE_CONNECTION_EVENT_LOG.store(previous, std::sync::atomic::Ordering::SeqCst);
        drop(restore);
    }

    /// Go `clientConn.Run` (`pkg/server/conn.go:1327`) warns `command
    /// dispatched failed` with `errStrForLog(err)`: the error's `Error()`
    /// text, class prefix included, and the statement `getLastStmtInConn`
    /// renders; NOWAIT's expected refusal is a debug line, not the warning.
    #[test]
    fn a_dispatch_failure_logs_the_error_text_go_prints() {
        let sink = Arc::new(tidb_log::MemorySink::default());
        let config = tidb_log::Config {
            level: "info".into(),
            disable_timestamp: true,
            ..tidb_log::Config::default()
        };
        let (logger, _) = tidb_log::init_test_logger(sink.clone(), &config).unwrap();
        let restore = tidb_log::replace_globals(logger);

        let duplicate =
            MysqlError::new(1062, *b"23000", "Duplicate entry '1' for key 't.PRIMARY'")
                .with_identity(Some(tidb_kv::kv_errors::ERR_KEY_EXISTS.identity()));
        let mut payload = vec![tidb_mysql::consts::ComQuery];
        payload.extend_from_slice(b"insert into t values (1)");
        let registry = PreparedStatementRegistry::default();
        log_dispatch_failure(
            &mut NoSession,
            7,
            &conn_info(),
            &payload,
            &registry,
            &duplicate,
        );
        let line = sink.last_line().expect("one warning");
        assert!(line.contains("command dispatched failed"), "{line}");
        assert!(
            line.contains("[kv:1062]Duplicate entry '1' for key 't.PRIMARY'"),
            "{line}"
        );
        assert!(line.contains("insert into t values (1)"), "{line}");
        assert!(line.contains("id:7, addr:127.0.0.1:50000"), "{line}");
        assert!(line.contains("user:root"), "{line}");

        let nowait = MysqlError::new(3572, *b"HY000", "NOWAIT").with_identity(Some(
            tidb_kv::tikv_errors::ERR_LOCK_ACQUIRE_FAIL_AND_NO_WAIT_SET.identity(),
        ));
        let before = sink.string().len();
        log_dispatch_failure(
            &mut NoSession,
            7,
            &conn_info(),
            &payload,
            &registry,
            &nowait,
        );
        assert_eq!(
            sink.string().len(),
            before,
            "a NOWAIT refusal is below info"
        );
        restore.restore();
    }
}

#[cfg(test)]
mod check_auth_plugin_tests {
    use tidb_session::domain::peer_address::PeerAddress;
    use tidb_privilege::{
        encode_password_for_plugin, PluginCredential,
    };

    use super::{check_auth_plugin, AuthPluginDecision, AuthPluginRefusal};
    use crate::auth_plugin_registry::AuthPluginRegistry;
    use crate::configured_user_store::ConfiguredUserStore;

    fn tcp() -> PeerAddress {
        PeerAddress::Tcp("127.0.0.1:4000".parse().expect("address"))
    }

    fn store() -> ConfiguredUserStore {
        // The bootstrapped table holds the passwordless `root`@`%`.
        use tidb_privilege::loaded::LoadedUser;
        let sha2 = encode_password_for_plugin("caching_sha2_password", &PluginCredential::By("p"))
            .expect("hash");
        ConfiguredUserStore::from_accounts(tidb_privilege::load::registry_from_user_rows([
            LoadedUser::new("root", "%", "mysql_native_password", ""),
            LoadedUser::new("sha2", "%", "caching_sha2_password", &sha2),
            LoadedUser::new("ldap", "%", "authentication_ldap_simple", "uid=ldap,dc=example,dc=com"),
            LoadedUser::new("tok", "%", "tidb_auth_token", ""),
            LoadedUser::new("sock", "%", "auth_socket", ""),
        ]))
    }

    /// Runs Go's `checkAuthPlugin` and returns the decision with the
    /// response plugin it leaves behind.
    fn check(
        users: &ConfiguredUserStore,
        server_plugin: &str,
        client_plugin: &str,
        plugin_auth: bool,
        user: &str,
        peer: PeerAddress,
    ) -> (Result<AuthPluginDecision, AuthPluginRefusal>, String) {
        let mut client_plugin = client_plugin.to_owned();
        let decision = check_auth_plugin(
            server_plugin,
            &mut client_plugin,
            plugin_auth,
            &tidb_keyspace::KeyspaceContext::unbound(),
            users,
            &mut user.to_owned(),
            &peer,
        );
        (decision, client_plugin)
    }

    /// The accounts of Go `TestMatchIdentityWithVariantsStarter`: two in the
    /// assigned `SYSTEM` keyspace, one in another keyspace.
    fn starter_store() -> ConfiguredUserStore {
        use tidb_privilege::loaded::LoadedUser;
        ConfiguredUserStore::from_accounts(tidb_privilege::load::registry_from_user_rows([
            LoadedUser::new("SYSTEM.test_user", "%", "mysql_native_password", ""),
            LoadedUser::new("SYSTEM.keao.yang", "%", "mysql_native_password", ""),
            LoadedUser::new("OTHER.test_user", "%", "mysql_native_password", ""),
        ]))
    }

    /// Go `matchIdentityWithVariants` under the `SYSTEM` prefix policy: an
    /// unprefixed name logs in as its `SYSTEM.` variant and becomes it; a
    /// name carrying another keyspace's prefix is `ErrUserPrefixMismatch`
    /// even though that account exists; a name with no variant account and
    /// no foreign prefix is left for the exact-name lookup.
    #[test]
    fn username_variants_rewrite_the_login_user() {
        let users = starter_store();
        let policy = tidb_keyspace::UsernamePolicy::Prefix {
            user_prefix: "SYSTEM".to_owned(),
        };
        let mut user = "test_user".to_owned();
        let identity = super::match_identity_with_variants(&policy, &users, &mut user, "localhost");
        assert!(matches!(identity, Ok(Some(_))));
        assert_eq!(user, "SYSTEM.test_user");

        let mut user = "keao.yang".to_owned();
        let identity = super::match_identity_with_variants(&policy, &users, &mut user, "localhost");
        assert!(matches!(identity, Ok(Some(_))));
        assert_eq!(user, "SYSTEM.keao.yang");

        let mut user = "OTHER.test_user".to_owned();
        let identity = super::match_identity_with_variants(&policy, &users, &mut user, "localhost");
        assert!(matches!(identity, Err(AuthPluginRefusal::UserPrefixMismatch)));
        assert_eq!(user, "OTHER.test_user");

        // An already-prefixed name has no variant and passes the policy.
        let mut user = "SYSTEM.test_user".to_owned();
        let identity = super::match_identity_with_variants(&policy, &users, &mut user, "localhost");
        assert!(matches!(identity, Ok(None)));
        assert_eq!(user, "SYSTEM.test_user");

        // Two dots fail the one-dot format, so no mismatch is claimed.
        let mut user = "a.b.c".to_owned();
        let identity = super::match_identity_with_variants(&policy, &users, &mut user, "localhost");
        assert!(matches!(identity, Ok(None)));
        assert_eq!(user, "a.b.c");
    }

    /// Go `TestMatchIdentityWithVariantsStarter` (`server/conn_test.go:79`):
    /// in Starter mode `checkAuthPlugin` resolves the login name through the
    /// keyspace's username variants and refuses another keyspace's prefix.
    #[test]
    fn match_identity_with_variants_starter() {
        if !tidb_config_kerneltype::is_next_gen() {
            // The starter deploy mode exists only in the nextgen kernel.
            return;
        }
        let restore_config = tidb_config::config_tree::config::restore_func();
        let original_mode = tidb_config_deploymode::get();
        tidb_config::config_tree::config::update_global(|config| {
            config.keyspace_name = "SYSTEM".into();
        });
        tidb_config_deploymode::set(tidb_config_deploymode::Mode::Starter).unwrap();

        let users = starter_store();
        let run = |user: &str, client_plugin: &str| {
            let mut user = user.to_owned();
            let mut client_plugin = client_plugin.to_owned();
            let decision = check_auth_plugin(
                "mysql_native_password",
                &mut client_plugin,
                true,
                &tidb_keyspace::KeyspaceContext::unbound(),
                &users,
                &mut user,
                &tcp(),
            );
            (decision, user)
        };
        let (decision, user) = run("test_user", "mysql_native_password");
        assert!(matches!(decision, Ok(AuthPluginDecision::Keep)));
        assert_eq!(user, "SYSTEM.test_user");

        let (decision, user) = run("keao.yang", "mysql_native_password");
        assert!(matches!(decision, Ok(AuthPluginDecision::Keep)));
        assert_eq!(user, "SYSTEM.keao.yang");

        let (decision, _) = run("OTHER.test_user", "mysql_native_password");
        assert!(matches!(decision, Err(AuthPluginRefusal::UserPrefixMismatch)));

        // `tidb_session_token` skips the stored-account lookup entirely.
        let (decision, user) = run("test_user", "tidb_session_token");
        assert!(matches!(decision, Ok(AuthPluginDecision::Keep)));
        assert_eq!(user, "test_user");

        tidb_config_deploymode::set(original_mode).unwrap();
        restore_config();
    }

    /// A connection routed to keyspace `ks_b` on a node configured for
    /// `ks_a` (design §6.1) resolves login names under `ks_b`'s policy (the
    /// one `KeyspaceContext::username_policy` gives `ks_b` in Starter or
    /// multi-keyspace mode): an unprefixed name becomes its `ks_b.` account,
    /// and the configured keyspace's prefix is another keyspace's. The policy
    /// is the argument, so the test leaves the process-wide mode alone.
    #[test]
    fn login_variants_use_the_routed_keyspace_prefix() {
        use tidb_privilege::loaded::LoadedUser;
        let users = ConfiguredUserStore::from_accounts(tidb_privilege::load::registry_from_user_rows([
            LoadedUser::new("ks_a.app", "%", "mysql_native_password", ""),
            LoadedUser::new("ks_b.app", "%", "mysql_native_password", ""),
        ]));
        let routed = tidb_keyspace::UsernamePolicy::Prefix { user_prefix: "ks_b".to_owned() };
        let run = |user: &str| {
            let mut user = user.to_owned();
            let mut client_plugin = "mysql_native_password".to_owned();
            let decision = super::check_auth_plugin_resolving(
                "mysql_native_password",
                &mut client_plugin,
                true,
                Some(&routed),
                &users,
                &mut user,
                &tcp(),
            );
            (decision, user)
        };
        let (decision, user) = run("app");
        assert!(matches!(decision, Ok(AuthPluginDecision::Keep)));
        assert_eq!(user, "ks_b.app");

        let (decision, user) = run("ks_b.app");
        assert!(matches!(decision, Ok(AuthPluginDecision::Keep)));
        assert_eq!(user, "ks_b.app");

        let (decision, _) = run("ks_a.app");
        assert!(matches!(decision, Err(AuthPluginRefusal::UserPrefixMismatch)));
    }

    /// On a multi-keyspace node outside Starter, a plain name routed to a
    /// keyspace logs in as that keyspace's prefixed account; an explicit
    /// prefix matches only its own account. A single-keyspace node outside
    /// Starter keeps its one exact lookup. (The node's mode is the
    /// `variants` argument, so the test leaves the process-wide mode alone.)
    #[test]
    fn multi_keyspace_login_resolves_plain_names_to_the_routed_keyspace() {
        use tidb_privilege::loaded::LoadedUser;
        let users = ConfiguredUserStore::from_accounts(tidb_privilege::load::registry_from_user_rows([
            LoadedUser::new("keyspace1.app", "%", "mysql_native_password", ""),
        ]));
        // The policy a multi-keyspace node gives the routed keyspace.
        let policy = tidb_keyspace::UsernamePolicy::Prefix { user_prefix: "keyspace1".to_owned() };
        let run = |user: &str, multi_keyspace: bool| {
            let mut user = user.to_owned();
            let mut client_plugin = "mysql_native_password".to_owned();
            let decision = super::check_auth_plugin_resolving(
                "mysql_native_password",
                &mut client_plugin,
                true,
                multi_keyspace.then_some(&policy),
                &users,
                &mut user,
                &tcp(),
            );
            (decision, user)
        };
        // Single keyspace outside Starter: the exact name only.
        let (decision, _) = run("app", false);
        assert!(matches!(decision, Err(AuthPluginRefusal::AccessDenied)));

        let (decision, user) = run("app", true);
        assert!(matches!(decision, Ok(AuthPluginDecision::Keep)));
        assert_eq!(user, "keyspace1.app");

        let (decision, user) = run("keyspace1.app", true);
        assert!(matches!(decision, Ok(AuthPluginDecision::Keep)));
        assert_eq!(user, "keyspace1.app");

        let (decision, _) = run("keyspace2.app", true);
        assert!(matches!(decision, Err(AuthPluginRefusal::UserPrefixMismatch)));

        let (decision, _) = run("other", true);
        assert!(matches!(decision, Err(AuthPluginRefusal::AccessDenied)));
    }

    /// Go `TestAuthPlugin2` (`server/conn_test.go:2040`): an account with no
    /// plugin to switch to (root, no password) is switched to native password
    /// when the client named none.
    #[test]
    fn a_passwordless_account_switches_to_native_password() {
        let users = store();
        let (decision, plugin) = check(
            &users,
            "mysql_native_password",
            "",
            true,
            "root",
            PeerAddress::Unix,
        );
        assert!(
            matches!(decision, Ok(AuthPluginDecision::Switch(p)) if p == "mysql_native_password")
        );
        assert_eq!(plugin, "mysql_native_password");
        // The client already speaks native password: nothing to switch.
        let (decision, _) = check(
            &users,
            "caching_sha2_password",
            "mysql_native_password",
            true,
            "root",
            tcp(),
        );
        assert!(matches!(decision, Ok(AuthPluginDecision::Keep)));
    }

    /// Go `TestMatchIdentityWithVariantsStarter`: the prefixed account serves
    /// the plain name, and another keyspace's prefix is refused.
    #[test]
    fn a_starter_login_matches_the_prefixed_account() {
        use tidb_privilege::loaded::LoadedUser;
        let users = ConfiguredUserStore::from_accounts(tidb_privilege::load::registry_from_user_rows(
            ["SYSTEM.test_user", "SYSTEM.keao.yang", "OTHER.test_user"]
                .map(|user| LoadedUser::new(user, "%", "mysql_native_password", "")),
        ));
        let policy = tidb_keyspace::UsernamePolicy::Prefix { user_prefix: "SYSTEM".to_owned() };
        let login = |user: &str| {
            let mut user = user.to_owned();
            super::match_identity_with_variants(&policy, &users, &mut user, "localhost").map(|_| user)
        };
        assert_eq!(login("test_user").unwrap(), "SYSTEM.test_user");
        assert_eq!(login("keao.yang").unwrap(), "SYSTEM.keao.yang");
        assert_eq!(login("SYSTEM.test_user").unwrap(), "SYSTEM.test_user");
        assert_eq!(login("nobody").unwrap(), "nobody");
        assert!(matches!(login("OTHER.test_user"), Err(super::AuthPluginRefusal::UserPrefixMismatch)));
    }

    /// Go `TestReadHandshakeGatewayTLSAttrStarter`'s attribute.
    #[test]
    fn the_gateway_attribute_names_its_tls_connection() {
        let state = super::gateway_tls_state(r#"{"CipherSuite":4865,"Version":771}"#).unwrap();
        assert_eq!((state.version, state.cipher_suite), (771, 4865));
        for value in ["", "{}", r#"{"Version":771}"#, r#"{"CipherSuite":4865}"#, "x"] {
            assert!(super::gateway_tls_state(value).is_none(), "{value}");
        }
    }

    /// Go `TestLDAPAuthSwitch` (`server/conn_test.go:2501`): an LDAP simple
    /// account is switched to its plugin, which the client is asked for as
    /// `mysql_clear_password`.
    #[test]
    fn an_ldap_account_switches_to_cleartext() {
        let users = store();
        let (decision, plugin) = check(
            &users,
            "mysql_native_password",
            "",
            true,
            "ldap",
            PeerAddress::Unix,
        );
        assert!(
            matches!(&decision, Ok(AuthPluginDecision::Switch(p)) if p == "authentication_ldap_simple")
        );
        assert_eq!(plugin, "authentication_ldap_simple");
        let extensions = AuthPluginRegistry::default();
        assert_eq!(
            extensions.client_plugin_name(&plugin),
            "mysql_clear_password"
        );
        assert_eq!(
            extensions.client_plugin_name("authentication_ldap_sasl"),
            "authentication_ldap_sasl_client"
        );
    }

    /// Reads one LDAP simple bind request (short-form lengths) and returns
    /// its message id, DN and password.
    fn read_simple_bind(tcp: &mut std::net::TcpStream) -> Option<(u8, String, String)> {
        use std::io::Read;
        let mut header = [0u8; 2];
        tcp.read_exact(&mut header).ok()?;
        let mut body = vec![0u8; usize::from(header[1])];
        tcp.read_exact(&mut body).ok()?;
        // 02 01 <id> 60 <len> 02 01 03 04 <dn len> <dn> 80 <pw len> <pw>
        let id = body[2];
        let dn_len = usize::from(body[9]);
        let dn = String::from_utf8(body[10..10 + dn_len].to_vec()).ok()?;
        let pw_len = usize::from(body[11 + dn_len]);
        let pw = String::from_utf8(body[12 + dn_len..12 + dn_len + pw_len].to_vec()).ok()?;
        Some((id, dn, pw))
    }

    /// Go `ConnectionVerification`'s `AuthLDAPSimple` branch: an
    /// `authentication_ldap_simple` account's stored DN binds with the
    /// cleartext password (NUL-terminated, as `mysql_clear_password` sends
    /// it) on a connection that first rebinds the root DN; the server's
    /// refusal is access denied.
    #[test]
    fn an_ldap_simple_account_binds_its_dn() {
        use std::io::Write;
        use tidb_privilege_ldap::LDAP_SIMPLE_AUTH_IMPL;
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind");
        let port = listener.local_addr().expect("addr").port();
        let binds = std::sync::Arc::new(tidb_goruntime::sync::Mutex::new(Vec::new()));
        let seen = std::sync::Arc::clone(&binds);
        std::thread::spawn(move || {
            for tcp in listener.incoming() {
                let Ok(mut tcp) = tcp else { return };
                let seen = std::sync::Arc::clone(&seen);
                std::thread::spawn(move || {
                    while let Some((id, dn, pw)) = read_simple_bind(&mut tcp) {
                        let ok = matches!(
                            (dn.as_str(), pw.as_str()),
                            ("cn=root,dc=example,dc=com", "rootpw") | ("uid=ldap,dc=example,dc=com", "secret")
                        );
                        seen.lock().unwrap().push(format!("{dn}/{pw}"));
                        // BindResponse: resultCode 0 or 49 (invalidCredentials).
                        let code = if ok { 0 } else { 49 };
                        let _ = tcp.write_all(&[0x30, 0x0c, 0x02, 0x01, id, 0x61, 0x07, 0x0a, 0x01, code, 0x04, 0x00, 0x04, 0x00]);
                    }
                });
            }
        });
        let users = store();
        let kind = tidb_session::domain::secure_transport::TransportKind::UnixSocket;
        // The first login loads the global variables, whose rebuild runs
        // every `SetGlobal` -- the LDAP ones with the table's (default)
        // values -- before this test configures the impl directly.
        assert!(users.authenticate("root", "localhost", &[0; 20], b"", kind).is_ok());
        LDAP_SIMPLE_AUTH_IMPL.set_ldap_server_host("127.0.0.1");
        LDAP_SIMPLE_AUTH_IMPL.set_ldap_server_port(i64::from(port));
        LDAP_SIMPLE_AUTH_IMPL.set_bind_root_dn("cn=root,dc=example,dc=com");
        LDAP_SIMPLE_AUTH_IMPL.set_bind_root_pw("rootpw");
        LDAP_SIMPLE_AUTH_IMPL.set_search_attr("uid");
        LDAP_SIMPLE_AUTH_IMPL.set_max_capacity(1);
        LDAP_SIMPLE_AUTH_IMPL.set_init_capacity(1);
        assert!(users.authenticate("ldap", "localhost", &[0; 20], b"secret\0", kind).is_ok());
        assert_eq!(
            users.authenticate("ldap", "localhost", &[0; 20], b"wrong\0", kind).unwrap_err(),
            crate::configured_user_store::AuthenticationFailure::AccessDenied
        );
        // Go `AuthLDAPSimple`: a password without its NUL is invalid before
        // any bind.
        assert_eq!(
            users.authenticate("ldap", "localhost", &[0; 20], b"secret", kind).unwrap_err(),
            crate::configured_user_store::AuthenticationFailure::AccessDenied
        );
        assert_eq!(
            *binds.lock().unwrap(),
            [
                "cn=root,dc=example,dc=com/rootpw",
                "uid=ldap,dc=example,dc=com/secret",
                "cn=root,dc=example,dc=com/rootpw",
                "uid=ldap,dc=example,dc=com/wrong",
            ]
        );
    }

    #[test]
    fn the_account_plugin_selects_the_switch() {
        let users = store();
        let (decision, plugin) = check(
            &users,
            "mysql_native_password",
            "mysql_native_password",
            true,
            "sha2",
            tcp(),
        );
        assert!(
            matches!(decision, Ok(AuthPluginDecision::Switch(p)) if p == "caching_sha2_password")
        );
        assert_eq!(plugin, "caching_sha2_password");
        // Server, client and account agree.
        let (decision, _) = check(
            &users,
            "caching_sha2_password",
            "caching_sha2_password",
            true,
            "sha2",
            tcp(),
        );
        assert!(matches!(decision, Ok(AuthPluginDecision::Keep)));
        // `tidb_auth_token` is asked for in cleartext.
        let (decision, plugin) = check(
            &users,
            "mysql_native_password",
            "mysql_native_password",
            true,
            "tok",
            tcp(),
        );
        assert!(
            matches!(decision, Ok(AuthPluginDecision::Switch(p)) if p == "mysql_clear_password")
        );
        assert_eq!(plugin, "mysql_clear_password");
    }

    /// MySQL 5.1 and older clients cannot switch: native password still
    /// works, any other account plugin is `ErrNotSupportedAuthMode`.
    #[test]
    fn a_client_without_plugin_auth_cannot_switch() {
        let users = store();
        let (decision, _) = check(&users, "mysql_native_password", "", false, "root", tcp());
        assert!(matches!(decision, Ok(AuthPluginDecision::Keep)));
        let (decision, _) = check(&users, "mysql_native_password", "", false, "sha2", tcp());
        assert!(matches!(
            decision,
            Err(AuthPluginRefusal::NotSupportedAuthMode)
        ));
    }

    /// No account matches: access denied before any exchange; a session token
    /// is always permitted and verified later.
    #[test]
    fn an_unknown_user_is_refused_unless_it_presents_a_session_token() {
        let users = store();
        let (decision, _) = check(
            &users,
            "mysql_native_password",
            "mysql_native_password",
            true,
            "nobody",
            tcp(),
        );
        assert!(matches!(decision, Err(AuthPluginRefusal::AccessDenied)));
        let (decision, plugin) = check(
            &users,
            "mysql_native_password",
            "tidb_session_token",
            true,
            "nobody",
            tcp(),
        );
        assert!(matches!(decision, Ok(AuthPluginDecision::Keep)));
        assert_eq!(plugin, "tidb_session_token");
    }

    /// `auth_socket` answers with the peer's OS user, and only on a Unix
    /// socket.
    #[test]
    fn auth_socket_needs_a_unix_socket() {
        let users = store();
        let (decision, _) = check(
            &users,
            "mysql_native_password",
            "mysql_native_password",
            true,
            "sock",
            tcp(),
        );
        assert!(matches!(decision, Err(AuthPluginRefusal::AccessDenied)));
        let (decision, plugin) = check(
            &users,
            "mysql_native_password",
            "mysql_native_password",
            true,
            "sock",
            PeerAddress::Unix,
        );
        assert!(matches!(decision, Ok(AuthPluginDecision::SocketUser)));
        assert_eq!(plugin, "auth_socket");
    }
}

/// The packet reads Go `clientConn.readPacket` makes while it authenticates:
/// the handshake's raw reader, or the command codec for `COM_CHANGE_USER`.
trait AuthPacketReader {
    fn sequence(&self) -> u8;
    fn set_sequence(&mut self, sequence: u8);
    fn compressed_sequence(&self) -> Option<u8> {
        None
    }
    fn set_compressed_sequence(&mut self, _sequence: u8) {}
    fn read_packet(&mut self) -> Result<Vec<u8>, PacketError>;
}

impl<R: std::io::Read> AuthPacketReader for PacketReader<R> {
    fn sequence(&self) -> u8 {
        PacketReader::sequence(self)
    }
    fn set_sequence(&mut self, sequence: u8) {
        PacketReader::set_sequence(self, sequence);
    }
    fn read_packet(&mut self) -> Result<Vec<u8>, PacketError> {
        crate::packet_io::count_read(PacketReader::read_packet(self))
    }
}

impl AuthPacketReader for PacketIo {
    fn sequence(&self) -> u8 {
        PacketIo::sequence(self)
    }
    fn set_sequence(&mut self, sequence: u8) {
        PacketIo::set_sequence(self, sequence);
    }
    fn compressed_sequence(&self) -> Option<u8> {
        PacketIo::compressed_sequence(self)
    }
    fn set_compressed_sequence(&mut self, sequence: u8) {
        PacketIo::set_compressed_sequence(self, sequence);
    }
    fn read_packet(&mut self) -> Result<Vec<u8>, PacketError> {
        PacketIo::read_packet(self)
    }
}

/// Go `clientConn`'s packet exchange while it authenticates (`writePacket`,
/// `readPacket` at the connection's running sequence), and its
/// `conn.AuthConn` during `authenticateWithPlugin`.
struct AuthExchange<'a, R: AuthPacketReader, O: ConnectionPacketOutput + ?Sized> {
    reader: &'a mut R,
    output: &'a mut O,
    sequence: &'a mut u8,
}

impl<R: AuthPacketReader, O: ConnectionPacketOutput + ?Sized> AuthExchange<'_, R, O> {
    /// Go `writePacket` + `flush`.
    fn write(&mut self, payload: &[u8]) -> Result<(), MysqlConnectionError> {
        write_payload(self.output, *self.sequence, payload)?;
        *self.sequence = self.sequence.wrapping_add(1);
        Ok(())
    }

    /// Go `readPacket`.
    fn read(&mut self) -> Result<Vec<u8>, MysqlConnectionError> {
        if let Some(compressed_sequence) = self.output.compressed_sequence() {
            self.reader.set_compressed_sequence(compressed_sequence);
        }
        self.reader.set_sequence(*self.sequence);
        let packet = self.reader.read_packet()?;
        if let Some(compressed_sequence) = self.reader.compressed_sequence() {
            self.output.set_compressed_sequence(compressed_sequence);
        }
        *self.sequence = self.reader.sequence();
        Ok(packet)
    }
}

impl<R: AuthPacketReader, O: ConnectionPacketOutput + ?Sized> tidb_extension::AuthConn for AuthExchange<'_, R, O> {
    /// Go `AuthConn.WriteAuthMoreData`.
    fn write_auth_more_data(&mut self, data: &[u8]) -> Result<(), String> {
        let mut packet = vec![1];
        packet.extend_from_slice(data);
        self.write(&packet)
            .map_err(|_| "authentication packet write failed".to_owned())
    }
    /// Go `AuthConn.ReadPacket`.
    fn read_packet(&mut self) -> Result<Vec<u8>, String> {
        self.read().map_err(|_| "authentication packet read failed".to_owned())
    }
    /// Go `AuthConn.Flush`: every packet `write` sends is already flushed.
    fn flush(&mut self) -> Result<(), String> {
        Ok(())
    }
}

/// What Go's `clientConn` authenticates an account against: the server's
/// accounts and plugins, the handshake's salt, and the connection.
struct AuthFacts<'a> {
    /// The keyspace the connection was routed to, whose username policy
    /// resolves the login name.
    keyspace: &'a tidb_keyspace::KeyspaceContext,
    users: &'a ConfiguredUserStore,
    extensions: &'a tidb_extension::SessionExtensions,
    salt: &'a [u8],
    peer_addr: &'a PeerAddress,
    stream: &'a ClientSocket,
    clients: &'a crate::sql_node::ServerClients,
    user_resource: &'a crate::user_connections::UserResource,
    transport_admission: crate::configured_user_store::TransportAdmission,
    tls_state: Option<tidb_variable::vars::TlsConnectionState>,
    /// Go `logutil.Logger(ctx)` of the connection.
    logger: tidb_log::Logger,
}

/// The error Go's authentication answers a refused login with.
enum AuthRefusal {
    /// A server error.
    Login(MysqlError),
    /// The account store's own failure; an undetermined result writes nothing.
    Storage(MysqlError),
    /// The connection failed mid-exchange: nothing more is written.
    Io(MysqlConnectionError),
}

impl AuthRefusal {
    fn login(code: u16, state: [u8; 5], message: impl Into<String>) -> Self {
        Self::Login(login_error(code, state, message))
    }

    /// Go's `zap.Error(err)` of the refusal.
    fn log_field(&self) -> tidb_log::Field {
        match self {
            Self::Login(error) | Self::Storage(error) => crate::zap_error(error.error_string()),
            Self::Io(error) => crate::zap_error(error),
        }
    }
}

/// Go's authentication of `user` with the client's `auth` response and
/// plugin: `checkAuthPlugin` and its `authSwitchRequest`, the plugin's own
/// exchange (`authSha` / `authSM3`), and `openSessionAndDoAuth`'s
/// connection counts and `Auth`. The handshake and `handleChangeUser` both
/// run it; `handshake` says which, where Go's two callers differ.
/// `auth_plugin` is Go `cc.authPlugin`, which a completed switch changes;
/// `auth_method` is the connection event's `AuthMethod`, and `user` is Go
/// `cc.user`, which a Starter username variant rewrites.
#[allow(clippy::too_many_arguments)]
fn authenticate<R: AuthPacketReader, O: ConnectionPacketOutput + ?Sized>(
    exchange: &mut AuthExchange<'_, R, O>,
    facts: &AuthFacts<'_>,
    handshake: bool,
    user: &mut String,
    auth: &[u8],
    mut client_plugin: String,
    plugin_auth: bool,
    auth_plugin: &mut String,
    auth_method: &mut String,
) -> Result<AuthenticatedIdentity, AuthRefusal> {
    let mut auth_response = auth.to_vec();
    let new_auth = answer_of_auth_plugin(exchange, facts, user, auth, &mut client_plugin, plugin_auth, auth_plugin, auth_method)
        .inspect_err(|refusal| {
            if handshake && plugin_auth {
                facts.logger.warn("failed to check the user authplugin", &[refusal.log_field()]);
            }
        })?;
    let user = user.as_str();
    // The handshake takes a non-empty answer (`len(newAuth) > 0`);
    // `handleChangeUser` any answer at all (`newpass != nil`), so an empty
    // switch response is an empty password.
    if let Some(data) = new_auth.filter(|data| !handshake || !data.is_empty()) {
        auth_response = data;
    }
    if handshake && plugin_auth && !is_known_auth_plugin(&client_plugin, facts.extensions) {
        facts
            .logger
            .warn("Unknown Auth Plugin", &[tidb_log::Field::new("plugin", tidb_log::Value::Str(client_plugin.clone()))]);
    }
    if handshake && !plugin_auth {
        // MySQL 5.1 and older clients don't support authentication plugins.
        facts.logger.warn("Client without Auth Plugin support; Please upgrade client", &[]);
        client_plugin = tidb_mysql::consts::AuthNativePassword.to_owned();
    }
    // Go `readOptionalSSLRequestAndHandshakeResponse`: the response plugin's
    // own exchange. `authSha`/`authSM3` implement neither the cached fast
    // path nor the RSA key exchange: they always answer `fastAuthFail` and
    // read the cleartext, NUL-trimmed; an empty response skips the exchange
    // (issue 40831).
    match client_plugin.as_str() {
        tidb_mysql::consts::AuthCachingSha2Password | tidb_mysql::consts::AuthTiDBSM3Password => {
            if !auth_response.is_empty() {
                let sm3 = client_plugin == tidb_mysql::consts::AuthTiDBSM3Password;
                exchange.write(&[SHA2_FAST_AUTH_COMMAND, SHA2_FAST_AUTH_FAIL]).map_err(|error| {
                    if sm3 {
                        facts.logger.error("authSM3 packet write failed", &[crate::zap_error(&error)]);
                    } else {
                        facts.logger.warn("authSha packet write failed", &[crate::zap_error(&error)]);
                    }
                    AuthRefusal::Io(error)
                })?;
                let cleartext = exchange.read().map_err(|error| {
                    if sm3 {
                        facts.logger.error("authSM3 packet read failed", &[crate::zap_error(&error)]);
                    } else {
                        facts.logger.warn("authSha packet read failed", &[crate::zap_error(&error)]);
                    }
                    AuthRefusal::Io(error)
                })?;
                let start = cleartext
                    .iter()
                    .position(|byte| *byte != 0)
                    .unwrap_or(cleartext.len());
                let end = cleartext
                    .iter()
                    .rposition(|byte| *byte != 0)
                    .map_or(start, |last| last + 1);
                auth_response = cleartext[start..end].to_vec();
            }
        }
        known if is_known_auth_plugin(known, facts.extensions) => {}
        // Only `readOptionalSSLRequestAndHandshakeResponse` refuses the rest;
        // `handleChangeUser` goes on, as for a client without plugins.
        _ if !handshake => {}
        _ => return Err(AuthRefusal::login(ER_UNKNOWN_ERROR, *b"HY000", "Unknown auth plugin")),
    }
    open_session_and_do_auth(exchange, facts, handshake, user, &auth_response, &client_plugin).inspect_err(|refusal| {
        if handshake {
            facts.logger.warn("open new session or authentication failure", &[refusal.log_field()]);
        }
    })
}

/// Go `checkAuthPlugin`'s answer: what the client says to the switch to the
/// account's plugin, if there is one.
#[allow(clippy::too_many_arguments)]
fn answer_of_auth_plugin<R: AuthPacketReader, O: ConnectionPacketOutput + ?Sized>(
    exchange: &mut AuthExchange<'_, R, O>,
    facts: &AuthFacts<'_>,
    user: &mut String,
    auth: &[u8],
    client_plugin: &mut String,
    plugin_auth: bool,
    auth_plugin: &mut String,
    auth_method: &mut String,
) -> Result<Option<Vec<u8>>, AuthRefusal> {
    let host = facts.peer_addr.host();
    match check_auth_plugin(
        auth_plugin,
        client_plugin,
        plugin_auth,
        facts.keyspace,
        facts.users,
        user,
        facts.peer_addr,
    ) {
        Ok(AuthPluginDecision::Keep) => Ok(None),
        Ok(AuthPluginDecision::Switch(plugin)) => {
            plugin.clone_into(auth_method);
            // Go `authSwitchRequest`: `authentication_ldap_sasl` sends the
            // SASL auth method name instead of the salt.
            let auth_data = if plugin == tidb_mysql::consts::AuthLDAPSASL {
                tidb_privilege_ldap::LDAP_SASL_AUTH_IMPL.get_sasl_auth_method().into_bytes()
            } else {
                facts.salt.to_vec()
            };
            let client_plugin_name = crate::auth_plugin_registry::client_plugin_name(facts.extensions, &plugin);
            // Go `authSwitchRequest`'s `FakeAuthSwitch`: the client plugin's
            // name is the response, and nothing is sent.
            if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/server/FakeAuthSwitch").is_some() {
                Ok(Some(client_plugin_name.as_bytes().to_vec()))
            } else {
                let request = AuthSwitchRequest::new(client_plugin_name, auth_data)
                    .map_err(|error| AuthRefusal::Io(MysqlConnectionError::Handshake(error.to_string())))?;
                exchange.write(&request.encode_payload()).map_err(AuthRefusal::Io)?;
                let data = exchange.read().map_err(|error| {
                    if matches!(error, MysqlConnectionError::Packet(PacketError::EndOfStream)) {
                        let message = "authSwitchRequest response fail due to connection has be closed by client-side";
                        facts.logger.warn(message, &[]);
                    } else {
                        facts.logger.warn("authSwitchRequest response fail", &[crate::zap_error(&error)]);
                    }
                    AuthRefusal::Io(error)
                })?;
                plugin.clone_into(auth_plugin);
                Ok(Some(data))
            }
        }
        // Go: the peer process's OS user is the `auth_socket` response.
        Ok(AuthPluginDecision::SocketUser) => match facts.stream.peer_os_user() {
            Ok(user) => Ok(Some(user.into_bytes())),
            Err(error) => Err(AuthRefusal::login(ER_UNKNOWN_ERROR, *b"HY000", error.to_string())),
        },
        Err(AuthPluginRefusal::AccessDenied) => {
            Err(AuthRefusal::login(
                ER_ACCESS_DENIED_ERROR,
                *b"28000",
                access_denied_message(user, &host, auth),
            ))
        }
        Err(AuthPluginRefusal::NotSupportedAuthMode) => {
            Err(AuthRefusal::login(
                tidb_mysql::errors::errcode::ErrNotSupportedAuthMode,
                *b"08004",
                tidb_mysql::errors::errname::ErrNotSupportedAuthMode.raw,
            ))
        }
        Err(AuthPluginRefusal::UserPrefixMismatch) => {
            Err(AuthRefusal::Login(MysqlError::from_terror(&tidb_server_err::ERR_USER_PREFIX_MISMATCH)))
        }
    }
}

/// The plugins whose response the server can check.
fn is_known_auth_plugin(plugin: &str, extensions: &tidb_extension::SessionExtensions) -> bool {
    use tidb_mysql::consts::*;
    [
        AuthCachingSha2Password,
        AuthTiDBSM3Password,
        AuthNativePassword,
        AuthSocket,
        AuthTiDBSessionToken,
        AuthTiDBAuthToken,
        AuthMySQLClearPassword,
        AuthLDAPSASL,
        AuthLDAPSimple,
    ]
    .contains(&plugin)
        || extensions.get_auth_plugin(plugin).is_some()
}

/// Go `openSessionAndDoAuth`: the connection counts, then `Auth`.
fn open_session_and_do_auth<R: AuthPacketReader, O: ConnectionPacketOutput + ?Sized>(
    exchange: &mut AuthExchange<'_, R, O>,
    facts: &AuthFacts<'_>,
    handshake: bool,
    user: &str,
    auth_response: &[u8],
    client_plugin: &str,
) -> Result<AuthenticatedIdentity, AuthRefusal> {
    let host = facts.peer_addr.host();
    // `openSession`'s `checkConnectionCount` (a change of user opened its
    // session before the plugin check), then `checkUserConnectionCount`.
    if handshake {
        facts.clients.check_connection_count().map_err(AuthRefusal::Login)?;
    }
    facts
        .user_resource
        .check_user_connection_count(facts.users, user, &host)
        .map_err(AuthRefusal::Login)?;
    // `auth_socket` is refused off a Unix socket.
    if !facts.peer_addr.is_unix_socket() && client_plugin == tidb_mysql::consts::AuthSocket {
        let error = tidb_server_err::ERR_ACCESS_DENIED_NO_PASSWORD.gen_with_stack_by_args(&[
            tidb_mysql::errors::FormatArg::from(user),
            tidb_mysql::errors::FormatArg::from(host.clone()),
        ]);
        return Err(AuthRefusal::login(
            tidb_errno::errcode::ErrAccessDeniedNoPassword,
            *b"28000",
            error.message(),
        ));
    }
    // The process-wide transport rule already ran before plugin selection.
    // This call consumes that proof and applies only the matched account's
    // own REQUIRE clause plus ordinary/bypassed identity authentication.
    let auth_result = facts.users.authenticate_with_plugin(
        user,
        &host,
        facts.salt,
        auth_response,
        client_plugin,
        facts.transport_admission.clone(),
        facts.tls_state.as_ref(),
        Some(exchange),
    );
    match auth_result {
        Ok(identity) => Ok(identity),
        // Go refuses this one BEFORE authenticating, with its own errno,
        // because it is a property of the connection and not of the account.
        Err(AuthenticationFailure::SecureTransportRequired) => Err(AuthRefusal::login(
            ER_SECURE_TRANSPORT_REQUIRED,
            *b"HY000",
            SECURE_TRANSPORT_REQUIRED_MESSAGE,
        )),
        Err(AuthenticationFailure::AccountLocked) => Err(AuthRefusal::login(
            ER_ACCOUNT_HAS_BEEN_LOCKED,
            *b"HY000",
            account_locked_message(user, &host),
        )),
        // Go's 3955: the account auto-locked itself after too many
        // consecutive wrong passwords, and the message names the lock time
        // remaining.
        Err(AuthenticationFailure::AutoLocked(lockout)) => Err(AuthRefusal::login(
            ER_USER_ACCESS_DENIED_BLOCKED_BY_PASSWORD_LOCK,
            *b"HY000",
            lockout.message(),
        )),
        // Go's 1862: the password verified but has expired, and the server
        // is not admitting expired logins into a sandbox session.
        Err(AuthenticationFailure::PasswordExpired) => Err(AuthRefusal::login(
            ER_MUST_CHANGE_PASSWORD_LOGIN,
            *b"HY000",
            tidb_privilege::PasswordExpiredLogin.message(),
        )),
        Err(AuthenticationFailure::Storage(error)) => Err(AuthRefusal::Storage(error)),
        Err(AuthenticationFailure::AccessDenied) => Err(AuthRefusal::login(
            ER_ACCESS_DENIED_ERROR,
            *b"28000",
            access_denied_message(user, &host, auth_response),
        )),
    }
}

/// Go `clientConn.connectInfo` / `onExtensionConnEvent`.
struct ConnectionExtensions {
    extensions: tidb_extension::SessionExtensions,
    info: tidb_extension::ConnEventInfo,
    /// The handshake ended well, as Go's `clientConn.handshake` without error.
    handshaken: bool,
    accepted: bool,
    /// The code of the error that refused the handshake, whose text is in
    /// `info.error`.
    refusal: u16,
    /// The wait for the next command, while the connection is in it: when it
    /// began, and the session's `wait_timeout`.
    reading: Option<(tidb_goruntime::time::Instant, std::time::Duration)>,
}
impl ConnectionExtensions {
    /// Keeps the error that ends the handshake.
    fn refuse(&mut self, error: &MysqlError) {
        self.refusal = error.code;
        self.info.error = Some(error.error_string());
    }

    /// Go `clientConn.connectInfo`.
    fn new(
        socket: &ClientSocket,
        peer: PeerAddress,
        connection_id: u64,
        server_port: Option<u16>,
    ) -> Result<Self, MysqlConnectionError> {
        let extensions = tidb_extension::get_extensions()
            .map_err(|error| MysqlConnectionError::Handshake(format!("{error:?}")))?
            .map(|es| es.new_session_extensions())
            .unwrap_or_default();
        let local = match socket.kind() {
            crate::client_socket::SocketKind::Tcp(s) => s.local_addr().ok(),
            #[cfg(unix)]
            crate::client_socket::SocketKind::Unix(_) => None,
        };
        let info = tidb_variable::connection_info::ConnectionInfo {
            connection_id,
            auth_method: tidb_mysql::AuthNativePassword.into(),
            connection_type: if peer.is_unix_socket() {
                "UnixSocket"
            } else {
                "TCP"
            }
            .into(),
            host: peer.host(),
            client_ip: peer.host(),
            client_port: match peer {
                PeerAddress::Tcp(a) => a.port().to_string(),
                PeerAddress::Unix => String::new(),
            },
            server_id: 1,
            server_ip: local
                .map(|a| a.ip().to_string())
                .unwrap_or_else(|| peer.host()),
            server_port: server_port
                .or_else(|| local.map(|a| a.port()))
                .map(i64::from)
                .unwrap_or(0),
            server_version: tidb_mysql::consts::runtime_versions().tidb_release_version,
            pid: i64::from(std::process::id()),
            server_os_login_user: nix::unistd::User::from_uid(nix::unistd::Uid::current())
                .ok()
                .flatten()
                .map(|u| u.gecos.to_string_lossy().into_owned())
                .unwrap_or_default(),
            os_version: tidb_sys_linux::os_version().unwrap_or_default(),
            ..Default::default()
        };
        Ok(Self {
            extensions,
            info: tidb_extension::ConnEventInfo {
                connection_info: info,
                session_alias: String::new(),
                active_roles: Vec::new(),
                error: None,
            },
            handshaken: false,
            accepted: false,
            refusal: 0,
            reading: None,
        })
    }
    /// Go `clientConn.onExtensionConnEvent`.
    fn emit(&self, tp: tidb_extension::ConnEventTp) {
        self.extensions.on_connection_event(tp, &self.info);
    }
}

#[cfg(all(test, unix))]
mod extension_connection_info_tests {
    use super::*;

    /// Go `commontest.TestExtensionConnEvent`'s connection fields, with `clientConn.PeerHost`'s Unix branch.
    #[test]
    fn test_extension_conn_event() {
        let (socket, _client) = std::os::unix::net::UnixStream::pair().unwrap();
        let events = ConnectionExtensions::new(
            &ClientSocket::from(socket),
            PeerAddress::Unix,
            42,
            Some(14000),
        )
        .unwrap();
        let info = events.info.connection_info;
        assert_eq!(info.connection_id, 42);
        assert_eq!(info.connection_type, "UnixSocket");
        assert_eq!(info.host, "localhost");
        assert_eq!(info.client_ip, "localhost");
        assert_eq!(info.server_ip, "localhost");
        assert_eq!(info.client_port, "");
        assert_eq!(info.server_port, 14000);
        assert!(info.is_secure_transport());
        assert_eq!(info.auth_method, tidb_mysql::AuthNativePassword);
    }
}
