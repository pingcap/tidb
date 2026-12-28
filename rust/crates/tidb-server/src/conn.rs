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

use std::fmt;
use std::sync::Arc;

use tidb_ast::{DmlStmt, Stmt};
use tidb_format_textrow::result_encoder::ResultEncoder;
use tidb_goruntime::time::Instant;
use tidb_mysql::consts::{self, command_name};
use tidb_protocol::{CompressionAlgorithm, PacketError};
use tidb_session::domain::peer_address::PeerAddress;
use tidb_terror::MysqlError;
use tidb_variable::wire_status::{WireStatus, SERVER_STATUS_MORE_RESULTS_EXISTS};

use crate::auth_exchange::AuthSwitchRequest;
use crate::client_socket::ClientSocket;
use crate::configured_user_store::{AuthenticatedIdentity, AuthenticationFailure, ConfiguredUserStore};
use crate::conn_stmt::{statement_id, PreparedStatementRegistry};
use crate::conn_stmt_retry::StmtRetrySafety;
use crate::connection_writers::{
    access_denied_message, account_locked_message, error_payload, plain_mysql_error, WireFraming,
};
use crate::driver::{QuerySession, QuerySessionFactory};
use crate::handshake::{
    parse_response, parse_response_header, InitialHandshake, CLIENT_COMPRESS, CLIENT_CONNECT_ATTRS,
    CLIENT_CONNECT_WITH_DB, CLIENT_FOUND_ROWS, CLIENT_PLUGIN_AUTH, CLIENT_PROTOCOL_41, CLIENT_SECURE_CONNECTION,
    CLIENT_SSL, CLIENT_TRANSACTIONS, CLIENT_ZSTD_COMPRESSION_ALGORITHM, DEFAULT_COLLATION_ID,
};
use crate::mysql_tls::{ClientStream, MysqlServerTls};
use crate::native_password::new_auth_salt;
use crate::packet_io::PacketIo;
use crate::query_metrics::QuerySqlType;
use crate::resultset::append_ok_like;
use crate::resultset_writer::{with_payload_buffer, write_result_set, ResultSetWriteError};
use crate::secure_transport::TransportKind;
use crate::sql_node::{ConnectionCancellation, ConnectionClose, ConnectionTracker, SessionContext};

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
pub(crate) fn decode_client_sql(bytes: &[u8], charset: &str) -> String {
    tidb_parser::carry_client_sql(bytes, tidb_charset::find_encoding(charset)).into_owned()
}

const CLIENT_DEPRECATE_EOF: u32 = 1 << 24;
/// `CLIENT_MULTI_STATEMENTS`: the client may send several statements in one
/// COM_QUERY. Go's server advertises it (`defaultCapability`), and
/// `handleQuery` consults the CLIENT's bit before running a split text.
pub(crate) const CLIENT_MULTI_STATEMENTS: u32 = 1 << 16;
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
/// Go's `mysql.ErrAccountHasBeenLocked` (`pkg/errno/errcode.go`): the login
/// errno an `ACCOUNT LOCK`'d (or ROLE) account gets, distinct from the
/// generic access-denied a bad password or unknown user gets.
const ER_ACCOUNT_HAS_BEEN_LOCKED: u16 = 3118;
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
    /// An error the client is told of, as Go `clientConn.writeError` sends it.
    Sql(MysqlError),
    /// Go `errors.Annotate`: a prepared statement's error with the statement,
    /// for the log and the extensions. The client is told of the error alone.
    Annotated(String, Box<Self>),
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
            Self::Sql(error) => formatter.write_str(&error.error_string()),
            Self::Annotated(message, error) => write!(formatter, "{message}: {error}"),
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
            Self::Annotated(_, error) => Some(error),
            Self::Handshake(_)
            | Self::ResultUndetermined(_)
            | Self::Sql(_)
            | Self::Panicked(_) => None,
        }
    }
}

impl MysqlConnectionError {
    /// Go `errors.Cause`.
    fn cause(&self) -> &Self {
        match self {
            Self::Annotated(_, error) => error.cause(),
            error => error,
        }
    }

    /// The error Go `clientConn.writeError` sends for this one.
    pub(crate) fn to_client_error(&self) -> MysqlError {
        match self.cause() {
            Self::Sql(error) => error.clone(),
            Self::Packet(PacketError::InvalidSequence { expected, received }) => MysqlError::new(
                tidb_errno::errcode::ErrInvalidSequence,
                *b"HY000",
                format!("invalid sequence, received {received} while expecting {expected}"),
            ),
            Self::Packet(PacketError::PacketTooLarge { .. }) => {
                MysqlError::from_terror(&tidb_server_err::ERR_NET_PACKET_TOO_LARGE.gen_with_stack_by_args(&[]))
            }
            Self::Packet(PacketError::EndOfStream) => MysqlError::unknown("EOF"),
            error => MysqlError::unknown(error.to_string()),
        }
    }

    /// Go `zap.Error(err)`.
    fn log_field(&self) -> tidb_log::Field {
        crate::zap_error(self)
    }
}

impl From<MysqlError> for MysqlConnectionError {
    fn from(error: MysqlError) -> Self {
        Self::Sql(error)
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

/// What `checkAuthPlugin` does with the connection after reading the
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
enum AuthPluginRefusal {
    /// `ErrAccessDenied`: no account matches, or `auth_socket` off a Unix
    /// socket.
    AccessDenied,
    /// `ErrNotSupportedAuthMode`: a client without plugin support for an
    /// account on another plugin.
    NotSupportedAuthMode,
}

/// What [`ClientConn::check_auth_plugin`] decides from the account's plugin:
/// `server_plugin` is `cc.authPlugin`, `client_plugin` is `resp.AuthPlugin`,
/// which a switch rewrites.
fn auth_plugin_decision(
    server_plugin: &str,
    client_plugin: &mut String,
    plugin_auth: bool,
    users: &ConfiguredUserStore,
    user: &str,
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
    let Some(mut user_plugin) = users.match_identity(user, &peer.host()) else {
        return Err(AuthPluginRefusal::AccessDenied);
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

/// Go `clientConn.matchIdentityWithVariants` with `checkUserVariantMismatch`:
/// takes the first spelling of `user` under `policy` that names an account.
/// Without one the name stays, unless it carries another keyspace's prefix.
fn match_identity_with_variants(
    users: &ConfiguredUserStore,
    policy: &tidb_keyspace::UsernamePolicy,
    user: &mut String,
    host: &str,
) -> Result<(), MysqlError> {
    let log = |name: &str, value: &str| tidb_log::Field::new(name, tidb_log::Value::Str(value.to_owned()));
    for variant in policy.get_username_variants(user) {
        if users.match_identity_account(&variant, host).is_some() {
            tidb_logutil::bg_logger().info(
                "found user identity with variants",
                &[log("user", user), log("matched-user", &variant), log("host", host)],
            );
            *user = variant;
            return Ok(());
        }
    }
    if policy.validate_username(user).is_err() && policy.validate_username_format(user) {
        tidb_logutil::bg_logger().warn(
            "username variants mismatch",
            &[log("user", user), log("assigned-keyspace", &tidb_keyspace::get_keyspace_name_by_settings())],
        );
        return Err(tidb_terror::MysqlError::from_terror(&tidb_server_err::ERR_USER_PREFIX_MISMATCH));
    }
    Ok(())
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

/// Go `clientConn` (`pkg/server/conn.go`): one client's connection, from the
/// greeting to its close.
pub(crate) struct ClientConn<'a, F: QuerySessionFactory> {
    factory: &'a F,
    users: &'a ConfiguredUserStore,
    tracker: &'a ConnectionTracker,
    tls: Option<&'a MysqlServerTls>,
    /// The peer may send a PROXY protocol header (Go `ppEnabled`).
    proxy_protocol: Option<&'a crate::proxy_protocol::ProxyProtocolListener>,
    connection_id: u64,
    pub(crate) pkt: PacketIo,
    /// Go `bufReadConn`: the byte stream under `pkt`, which TLS replaces.
    stream: ClientStream,
    /// The socket itself: a client's EOF, its process and its address.
    socket: ClientSocket,
    /// Go `cc.server.capability`.
    server_capability: u32,
    /// Go `capability`: 0 until the handshake response is accepted.
    pub(crate) capability: u32,
    user: String,
    dbname: String,
    salt: [u8; crate::native_password::HANDSHAKE_SALT_LEN],
    collation: u8,
    attrs: std::collections::BTreeMap<String, String>,
    /// Go `authPlugin`: the greeting's plugin, until a switch completes.
    auth_plugin: String,
    peer: PeerAddress,
    /// Go `getTLSState`.
    tls_conn_state: Option<tidb_variable::vars::TlsConnectionState>,
    /// The verdict on the connection's transport, which the account verifier
    /// uses again.
    transport_admission: Option<crate::configured_user_store::TransportAdmission>,
    zstd_level: i32,
    /// The account the session runs as (Go `SessionVars.User`).
    identity: Option<AuthenticatedIdentity>,
    cancellation: ConnectionCancellation,
    close: ConnectionClose,
    pub(crate) events: ConnectionExtensions,
    pub(crate) ctx: Option<F::Session>,
    /// Go opens the session before it knows the account. This one opens after
    /// `Auth`; until then this says that Go's exists and passed its checks.
    session_checked: bool,
    pub(crate) stmts: PreparedStatementRegistry,
    /// Go `s.clients[cc.connectionID]`, deleted by `Close`.
    client_registration: Option<crate::sql_node::ActiveSocketRegistration>,
    /// Go `logutil.Logger(ctx)`.
    logger: tidb_log::Logger,
    pub(crate) commands: ConnectionCommandCounts,
    /// The commands that ended well (the report's).
    pub(crate) queries: u64,
    /// Go `lastActive`: when the last command ended.
    last_active: Instant,
    /// Go `isConnectionAlive`, once the client's socket is read ahead.
    connection_alive: Option<ConnectionAliveFn>,
    /// Go `StmtCtx.StmtType` for the metrics, or "general": the last
    /// statement's, which a command without one keeps.
    pub(crate) sql_type: &'static str,
    /// Go `querySQLType`: the type of the command's one statement.
    pub(crate) query_sql_type: QuerySqlType,
    /// Go `SessionVars.InMultiStmts`.
    multi_statement: bool,
    /// Go `sessionctx.LastExecuteDDL`: the last statement that ran was a DDL.
    pub(crate) last_execute_ddl: bool,
    /// The handshake ended well.
    handshaken: bool,
    accepted: bool,
    /// What the report calls a handshake that an error answered.
    refused_as: ConnectionExit,
}

/// Go `handshake.Response41`, as the authentication reads and rewrites it.
struct AuthResponse {
    auth: Vec<u8>,
    auth_plugin: String,
    /// `Capability & ClientPluginAuth`.
    plugin_auth: bool,
}

impl<'a, F: QuerySessionFactory> ClientConn<'a, F> {
    /// Go `newClientConn` with `setConn`.
    fn new(
        stream: ClientSocket,
        peer: PeerAddress,
        connection_id: u64,
        cancellation: ConnectionCancellation,
        factory: &'a F,
        users: &'a ConfiguredUserStore,
        tracker: &'a ConnectionTracker,
        runtime: MysqlConnectionRuntime<'a>,
    ) -> Result<Self, MysqlConnectionError> {
        let logger = tidb_logutil::with_conn_id(&tidb_logutil::bg_logger(), connection_id);
        let events = ConnectionExtensions::new(&stream, peer, connection_id, runtime.server_port)
            .inspect_err(|error| logger.error("error in get extensions", &[crate::zap_error(error)]))?;
        // A KILL shuts the raw socket down from another thread, so it keeps
        // its own descriptor: a TLS session cannot be cloned, and shutting
        // the descriptor down is what wakes a blocked read either way.
        let socket = stream.try_clone().map_err(MysqlConnectionError::Io)?;
        let stream = ClientStream::plain(stream);
        Ok(Self {
            factory,
            users,
            tracker,
            tls: runtime.tls,
            proxy_protocol: runtime.proxy_protocol,
            connection_id,
            pkt: PacketIo::new(stream.clone(), runtime.max_allowed_packet)?,
            stream,
            socket,
            server_capability: SERVER_CAPABILITIES | if runtime.tls.is_some() { CLIENT_SSL } else { 0 },
            capability: 0,
            user: String::new(),
            dbname: String::new(),
            salt: new_auth_salt(),
            collation: DEFAULT_COLLATION_ID,
            attrs: Default::default(),
            auth_plugin: tidb_mysql::consts::AuthNativePassword.to_owned(),
            peer,
            tls_conn_state: None,
            transport_admission: None,
            zstd_level: 0,
            identity: None,
            cancellation,
            close: ConnectionClose::default(),
            events,
            ctx: None,
            session_checked: false,
            stmts: PreparedStatementRegistry::default(),
            client_registration: runtime.client_registration,
            logger,
            commands: ConnectionCommandCounts::default(),
            queries: 0,
            last_active: Instant::now(),
            connection_alive: None,
            sql_type: "general",
            query_sql_type: QuerySqlType::Other,
            multi_statement: false,
            last_execute_ddl: false,
            handshaken: false,
            accepted: false,
            refused_as: ConnectionExit::AuthenticationRejected,
        })
    }

    /// Go `clientConn.handshake`. An error the client can be told of has been
    /// answered.
    fn handshake(&mut self) -> Result<(), MysqlConnectionError> {
        self.write_initial_handshake().inspect_err(|error| {
            if matches!(error, MysqlConnectionError::Packet(PacketError::EndOfStream)) {
                self.logger.debug("Could not send handshake due to connection has be closed by client-side", &[]);
            } else {
                self.logger.debug("Write init handshake to client fail", &[crate::zap_error(error)]);
            }
        })?;
        if let Err(error) = self.read_optional_ssl_request_and_handshake_response() {
            if let Err(error) = self.write_error(&error) {
                self.logger.debug("writeError failed", &[crate::zap_error(&error)]);
            }
            // Go's buffered reader already took what the client sent: closing
            // a socket with unread bytes resets it, which can drop the answer.
            let _ = self.socket.recv_nonblocking(&mut [0; 16 << 10]);
            return Err(error);
        }
        let ctx = self.ctx.as_mut().expect("an authenticated connection has a session");
        if let Err(error) = crate::init_connect::init_connect(ctx, self.connection_id, &self.user, &self.peer.host()) {
            let error = MysqlConnectionError::Sql(error);
            if let Err(error) = self.write_error(&error) {
                tidb_logutil::terror_log(error);
            }
            return Err(error);
        }
        // Go writes this OK by hand: `init_connect` leaves no trace in it.
        let mut data = vec![0, 0, 0];
        if self.capability & CLIENT_PROTOCOL_41 != 0 {
            data.extend_from_slice(&WireStatus::AUTOCOMMIT.bits().to_le_bytes());
            data.extend_from_slice(&[0, 0]);
        }
        self.write_auth_packet(&data)
            .inspect_err(|error| self.logger.debug("write response to client failed", &[crate::zap_error(error)]))?;
        self.pkt.reset_sequences();
        // With mysql --compression-algorithms=zlib,zstd both flags are set,
        // the result is Zlib.
        self.pkt.set_compression_algorithm(self.compression_algorithm().0)?;
        self.pkt.set_zstd_level(self.zstd_level);
        self.handshaken = true;
        Ok(())
    }

    /// The codec that the client's capabilities chose, and Go's
    /// `mysql.Compression…` number of it.
    fn compression_algorithm(&self) -> (CompressionAlgorithm, u8) {
        if self.capability & CLIENT_COMPRESS != 0 {
            (CompressionAlgorithm::Zlib, tidb_mysql::consts::CompressionZlib)
        } else if self.capability & CLIENT_ZSTD_COMPRESSION_ALGORITHM != 0 {
            (CompressionAlgorithm::Zstd, tidb_mysql::consts::CompressionZstd)
        } else {
            (CompressionAlgorithm::None, tidb_mysql::consts::CompressionNone)
        }
    }

    /// Go `clientConn.writeInitialHandshake`: the greeting, unless the server
    /// is full.
    fn write_initial_handshake(&mut self) -> Result<(), MysqlConnectionError> {
        // Go opens a session to read the plugin: `openSession`'s
        // `checkConnectionCount`.
        self.tracker.clients.check_connection_count()?;
        self.auth_plugin = self.users.default_authentication_plugin();
        let handshake = InitialHandshake {
            // Go `dump.Uint32(data, uint32(cc.connectionID))`.
            connection_id: self.connection_id as u32,
            salt: self.salt.to_vec(),
            capability: self.server_capability,
            collation: self.collation,
            // The one constant word: the greeting precedes any session.
            status_flags: WireStatus::AUTOCOMMIT.bits(),
            server_version: tidb_mysql::runtime_versions().server_version,
            auth_plugin: self.auth_plugin.clone(),
        };
        let payload = handshake
            .encode_payload()
            .map_err(|error| MysqlConnectionError::Handshake(error.to_string()))?;
        Ok(self.write_auth_packet(&payload)?)
    }

    /// Go `clientConn.readOptionalSSLRequestAndHandshakeResponse`.
    fn read_optional_ssl_request_and_handshake_response(&mut self) -> Result<(), MysqlConnectionError> {
        if let Some(listener) = self.proxy_protocol {
            self.peer = client_behind_proxy(listener, &self.socket, self.peer, &mut self.events.info.connection_info)?;
        }
        let mut data = self.pkt.read_packet().inspect_err(|error| {
            if matches!(error, PacketError::EndOfStream) {
                self.logger
                    .debug("wait handshake response fail due to connection has be closed by client-side", &[]);
            } else {
                self.logger.debug("wait handshake response fail", &[crate::zap_error(error)]);
            }
        })?;
        if data.len() < 2 {
            let data = tidb_log::Value::Str(String::from_utf8_lossy(&data).into_owned());
            self.logger
                .warn("got malformed handshake response", &[tidb_log::Field::new("packetData", data)]);
            return Err(malformed_packet().into());
        }
        // A client before 4.1 is known by the first two bytes, whatever
        // follows them.
        if u32::from(u16::from_le_bytes([data[0], data[1]])) & CLIENT_PROTOCOL_41 == 0 {
            self.logger
                .warn("ClientProtocol41 flag is not set, please upgrade client", &[]);
            return Err(not_supported_auth_mode().into());
        }
        // A response that sets CLIENT_SSL while the server holds a TLS config
        // is a *truncated* one: the socket is upgraded and the client repeats
        // the full response over the encrypted stream.
        let header = parse_response_header(&data).map_err(handshake_response_error)?.0;
        if let Some(tls) = self.tls.filter(|_| header.capability & CLIENT_SSL != 0) {
            self.stream.upgrade_to_tls(tls).map_err(MysqlConnectionError::Io)?;
            data = self.pkt.read_packet().inspect_err(|error| {
                self.logger
                    .warn("read handshake response failure after upgrade to TLS", &[crate::zap_error(error)]);
            })?;
        }
        let response = parse_response(&data).map_err(handshake_response_error)?;
        let gateway_tls = gateway_tls_of(response.capability, &response.attrs);
        let transport = if self.peer.is_unix_socket() {
            TransportKind::UnixSocket
        } else if self.stream.is_tls() {
            TransportKind::DirectTls
        } else if gateway_tls.is_some() {
            TransportKind::GatewayTls
        } else {
            TransportKind::PlainTcp
        };
        self.tls_conn_state = gateway_tls.or_else(|| self.stream.tls_connection_state());
        // An insecure transport is refused before an account plugin is asked
        // for. The account verifier consumes this very decision instead of
        // reading the global again after an interactive exchange.
        let admission = self.users.admit_transport(transport).map_err(|_| {
            let error = secure_transport_required();
            tidb_logutil::terror_log(error.error_string());
            error
        })?;
        self.transport_admission = Some(
            admission
                .with_verified_client_certificate(self.stream.has_verified_client_certificate())
                .with_tls_peer(self.stream.verified_tls_peer()),
        );
        self.capability = response.capability & self.server_capability;
        // Handshake parsing is byte-authoritative, matching Go strings. The
        // account and session owners are UTF-8-native, so conversion is
        // explicit at this boundary.
        self.user = response.user.to_string_lossy().into_owned();
        self.dbname = response.db_name.to_string_lossy().into_owned();
        self.collation = response.collation;
        self.attrs = response
            .attrs
            .iter()
            .map(|(key, value)| (key.to_string_lossy().into_owned(), value.to_string_lossy().into_owned()))
            .collect();
        self.zstd_level = response.zstd_level;
        self.bind_close_wake()?;
        let mut resp = AuthResponse {
            auth: response.auth.to_vec(),
            auth_plugin: String::from_utf8_lossy(response.auth_plugin.as_bytes()).into_owned(),
            plugin_auth: self.capability & CLIENT_PLUGIN_AUTH != 0,
        };
        self.handle_auth_plugin(&mut resp)?;
        match resp.auth_plugin.as_str() {
            tidb_mysql::consts::AuthCachingSha2Password => resp.auth = self.auth_sha(&resp)?,
            tidb_mysql::consts::AuthTiDBSM3Password => resp.auth = self.auth_sm3(&resp)?,
            tidb_mysql::consts::AuthTiDBAuthToken => {}
            known if is_known_auth_plugin(known, &self.events.extensions) => {}
            _ => return Err(login_error(ER_UNKNOWN_ERROR, *b"HY000", "Unknown auth plugin").into()),
        }
        self.open_session_and_do_auth(&resp.auth, &resp.auth_plugin).inspect_err(|error| {
            self.logger.warn("open new session or authentication failure", &[error.log_field()]);
        })
    }

    /// The KILL handle is bound to this connection's own socket, so a `KILL`
    /// reaching a connection that is idle between commands wakes it up.
    fn bind_close_wake(&mut self) -> Result<(), MysqlConnectionError> {
        let socket = self.socket.try_clone().map_err(MysqlConnectionError::Io)?;
        // Go `conn.attrs[tidbGatewayAttrsConnKey]`.
        let gateway_conn_id = self
            .attrs
            .get(crate::standby_node::TIDB_GATEWAY_ATTRS_CONN_KEY)
            .cloned()
            .unwrap_or_default();
        self.close = ConnectionClose::with_wake(move |normal_close_msg| {
            let _ = socket.shutdown(std::net::Shutdown::Both);
            crate::standby_node::record_killed_conn_normal_close(&gateway_conn_id, normal_close_msg);
        });
        Ok(())
    }

    /// Go `clientConn.handleAuthPlugin`.
    fn handle_auth_plugin(&mut self, resp: &mut AuthResponse) -> Result<(), MysqlConnectionError> {
        if resp.plugin_auth {
            let new_auth = self.check_auth_plugin(resp).inspect_err(|error| {
                self.logger.warn("failed to check the user authplugin", &[error.log_field()]);
            })?;
            if let Some(new_auth) = new_auth.filter(|new_auth| !new_auth.is_empty()) {
                resp.auth = new_auth;
            }
            if !is_known_auth_plugin(&resp.auth_plugin, &self.events.extensions) {
                let plugin = tidb_log::Value::Str(resp.auth_plugin.clone());
                self.logger
                    .warn("Unknown Auth Plugin", &[tidb_log::Field::new("plugin", plugin)]);
            }
        } else {
            // MySQL 5.1 and older clients don't support authentication plugins.
            self.logger
                .warn("Client without Auth Plugin support; Please upgrade client", &[]);
            self.check_auth_plugin(resp)?;
            tidb_mysql::consts::AuthNativePassword.clone_into(&mut resp.auth_plugin);
        }
        Ok(())
    }

    /// Go `clientConn.checkAuthPlugin`: the response to use in place of the
    /// client's, where the account's plugin asks for one.
    fn check_auth_plugin(&mut self, resp: &mut AuthResponse) -> Result<Option<Vec<u8>>, MysqlConnectionError> {
        if !self.session_checked {
            self.open_session()?;
        }
        let host = self.peer.host();
        if tidb_config_deploymode::is_starter() && resp.auth_plugin != tidb_mysql::consts::AuthTiDBSessionToken {
            match_identity_with_variants(self.users, &tidb_keyspace::get_username_policy(), &mut self.user, &host)?;
        }
        let decision = auth_plugin_decision(
            &self.auth_plugin,
            &mut resp.auth_plugin,
            resp.plugin_auth,
            self.users,
            &self.user,
            &self.peer,
        );
        match decision {
            Ok(AuthPluginDecision::Keep) => Ok(None),
            Ok(AuthPluginDecision::Switch(plugin)) => self.auth_switch_request(&plugin).map(Some),
            // Go: the peer process's OS user is the `auth_socket` response.
            Ok(AuthPluginDecision::SocketUser) => match self.socket.peer_os_user() {
                Ok(user) => Ok(Some(user.into_bytes())),
                Err(error) => Err(MysqlError::unknown(error.to_string()).into()),
            },
            Err(AuthPluginRefusal::AccessDenied) => {
                let message = access_denied_message(&self.user, &host, &resp.auth);
                Err(login_error(ER_ACCESS_DENIED_ERROR, *b"28000", message).into())
            }
            Err(AuthPluginRefusal::NotSupportedAuthMode) => Err(not_supported_auth_mode().into()),
        }
    }

    /// Go `clientConn.authSwitchRequest`.
    fn auth_switch_request(&mut self, plugin: &str) -> Result<Vec<u8>, MysqlConnectionError> {
        let client_plugin = crate::auth_plugin_registry::client_plugin_name(&self.events.extensions, plugin);
        // The client plugin's name is the response, and nothing is sent.
        if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/server/FakeAuthSwitch").is_some() {
            return Ok(client_plugin.into_bytes());
        }
        // `authentication_ldap_sasl` sends the SASL method's name for the salt.
        let data = if plugin == tidb_mysql::consts::AuthLDAPSASL {
            tidb_privilege_ldap::LDAP_SASL_AUTH_IMPL.get_sasl_auth_method().into_bytes()
        } else {
            self.salt.to_vec()
        };
        let request = AuthSwitchRequest::new(client_plugin, data)
            .map_err(|error| MysqlConnectionError::Handshake(error.to_string()))?;
        self.write_auth_packet(&request.encode_payload())
            .inspect_err(|error| self.logger.debug("write response to client failed", &[crate::zap_error(error)]))?;
        let resp = self.pkt.read_packet().inspect_err(|error| {
            if matches!(error, PacketError::EndOfStream) {
                self.logger
                    .warn("authSwitchRequest response fail due to connection has be closed by client-side", &[]);
            } else {
                self.logger.warn("authSwitchRequest response fail", &[crate::zap_error(error)]);
            }
        })?;
        plugin.clone_into(&mut self.auth_plugin);
        Ok(resp)
    }

    /// Go `clientConn.authSha`: neither the cached fast path nor the RSA key
    /// exchange exists, so the client is always asked for the cleartext. An
    /// empty response skips the exchange (issue 40831).
    fn auth_sha(&mut self, resp: &AuthResponse) -> Result<Vec<u8>, MysqlConnectionError> {
        if resp.auth.is_empty() {
            return Ok(Vec::new());
        }
        self.write_auth_packet(&[SHA2_FAST_AUTH_COMMAND, SHA2_FAST_AUTH_FAIL])
            .inspect_err(|error| self.logger.warn("authSha packet write failed", &[crate::zap_error(error)]))?;
        let data = self
            .pkt
            .read_packet()
            .inspect_err(|error| self.logger.warn("authSha packet read failed", &[crate::zap_error(error)]))?;
        Ok(trim_nuls(&data).to_vec())
    }

    /// Go `clientConn.authSM3`: [`Self::auth_sha`] with its own log lines.
    fn auth_sm3(&mut self, resp: &AuthResponse) -> Result<Vec<u8>, MysqlConnectionError> {
        if resp.auth.is_empty() {
            return Ok(Vec::new());
        }
        self.write_auth_packet(&[SHA2_FAST_AUTH_COMMAND, SHA2_FAST_AUTH_FAIL])
            .inspect_err(|error| self.logger.error("authSM3 packet write failed", &[crate::zap_error(error)]))?;
        let data = self
            .pkt
            .read_packet()
            .inspect_err(|error| self.logger.error("authSM3 packet read failed", &[crate::zap_error(error)]))?;
        Ok(trim_nuls(&data).to_vec())
    }

    /// Go `clientConn.openSession`, as far as it does not need the account:
    /// `OpenCtx` refuses an unknown collation, then `checkConnectionCount`.
    fn open_session(&mut self) -> Result<(), MysqlConnectionError> {
        if let Err(error) = tidb_charset::get_collation_by_id(i32::from(self.collation)) {
            self.refused_as = ConnectionExit::SessionRejected;
            return Err(MysqlError::unknown(error.to_string()).into());
        }
        self.tracker.clients.check_connection_count()?;
        self.session_checked = true;
        Ok(())
    }

    /// Go `clientConn.openSessionAndDoAuth`.
    fn open_session_and_do_auth(&mut self, auth: &[u8], auth_plugin: &str) -> Result<(), MysqlConnectionError> {
        if !self.session_checked {
            self.open_session()?;
        }
        let host = self.peer.host();
        self.tracker
            .user_resource
            .check_user_connection_count(self.users, &self.user, &host)?;
        if !self.peer.is_unix_socket() && auth_plugin == tidb_mysql::consts::AuthSocket {
            let error = tidb_server_err::ERR_ACCESS_DENIED_NO_PASSWORD
                .gen_with_stack_by_args(&[self.user.as_str().into(), host.as_str().into()]);
            return Err(MysqlError::from_terror(&error).into());
        }
        // The process-wide transport rule already ran before plugin selection:
        // this applies only the account's own REQUIRE clause.
        let admission = self.transport_admission.clone().expect("the handshake admitted the transport");
        let identity = self
            .users
            .authenticate_with_plugin(
                &self.user,
                &host,
                &self.salt,
                auth,
                auth_plugin,
                admission,
                self.tls_conn_state.as_ref(),
                Some(&mut self.pkt),
            )
            .map_err(|failure| match failure {
                AuthenticationFailure::SecureTransportRequired => secure_transport_required(),
                AuthenticationFailure::AccountLocked => {
                    login_error(ER_ACCOUNT_HAS_BEEN_LOCKED, *b"HY000", account_locked_message(&self.user, &host))
                }
                // The account locked itself after too many wrong passwords.
                AuthenticationFailure::AutoLocked(lockout) => {
                    login_error(ER_USER_ACCESS_DENIED_BLOCKED_BY_PASSWORD_LOCK, *b"HY000", lockout.message())
                }
                // The password is right but has expired, and the server does
                // not admit expired logins into a sandbox session.
                AuthenticationFailure::PasswordExpired => login_error(
                    ER_MUST_CHANGE_PASSWORD_LOGIN,
                    *b"HY000",
                    tidb_privilege::PasswordExpiredLogin.message(),
                ),
                AuthenticationFailure::Storage(error) => error,
                AuthenticationFailure::AccessDenied => login_error(
                    ER_ACCESS_DENIED_ERROR,
                    *b"28000",
                    access_denied_message(&self.user, &host, auth),
                ),
            })?;
        self.refused_as = ConnectionExit::SessionRejected;
        // The server has work now (see `hold_huge_heap`).
        tidb_goruntime::huge_text::allow_huge_heap();
        self.identity = Some(identity);
        self.open_ctx()?;
        // A database that does not exist ends the connection with its own
        // error; without one the session's `CurrentDB` stays empty.
        if !self.dbname.is_empty() {
            let dbname = std::mem::take(&mut self.dbname);
            let (_, used) = self.use_db(&dbname);
            self.dbname = dbname;
            used?;
        }
        Ok(())
    }

    /// Go `TiDBDriver.OpenCtx` for the connection's account: its session
    /// becomes the connection's.
    fn open_ctx(&mut self) -> Result<(), MysqlError> {
        let context = SessionContext {
            connection_id: self.connection_id,
            peer_addr: self.peer,
            identity: self.identity.clone().expect("a session opens for an account"),
            client_capability: self.capability,
            tls_state: self.tls_conn_state.clone(),
            compression_algorithm: self.compression_algorithm().1,
            compression_level: self.zstd_level,
            cancellation: self.cancellation.clone(),
            close: self.close.clone(),
        };
        let mut ctx = open_session_with_collation(self.factory, context, self.collation)?;
        ctx.set_connection_attributes(self.attrs.clone());
        self.connect_info();
        ctx.set_extensions(self.events.extensions.clone(), self.events.info.connection_info.clone());
        ctx.attach_client_conn_writer();
        self.ctx = Some(ctx);
        Ok(())
    }

    /// Go `clientConn.connectInfo`: what the connection's events tell of it.
    fn connect_info(&mut self) {
        let info = &mut self.events.info.connection_info;
        info.user.clone_from(&self.user);
        info.db.clone_from(&self.dbname);
        info.attributes.clone_from(&self.attrs);
        info.auth_method.clone_from(&self.auth_plugin);
        let (conn_type, tls_state) = conn_type_and_tls_state(&self.peer, self.tls_conn_state.as_ref());
        conn_type.clone_into(&mut info.connection_type);
        info.ssl_version = match tls_state.map(|state| state.version) {
            None => String::new(),
            Some(0x0303) => "TLSv1.2".into(),
            Some(0x0304) => "TLSv1.3".into(),
            Some(version) => format!("Unknown TLS version: {version}"),
        };
    }

    /// Go `clientConn.onExtensionConnEvent`: the session's own fields, where
    /// it has them.
    fn on_extension_conn_event(&mut self, tp: tidb_extension::ConnEventTp, error: Option<String>) {
        match self.ctx.as_ref().and_then(QuerySession::extension_connection_event_info) {
            Some(info) => self.events.info = info,
            None if !self.handshaken => self.connect_info(),
            None => {}
        }
        self.events.info.error = error;
        self.events.emit(tp);
    }

    /// Go `cc.ctx`.
    pub(crate) fn ctx(&mut self) -> &mut F::Session {
        self.ctx.as_mut().expect("an open session")
    }

    /// Go `cc.ctx.Status()`.
    pub(crate) fn wire_status(&self) -> WireStatus {
        self.ctx.as_ref().expect("an open session").wire_status()
    }

    /// What the client negotiated of a result set's packets.
    pub(crate) fn framing(&self) -> WireFraming {
        WireFraming {
            deprecate_eof: self.capability & CLIENT_DEPRECATE_EOF != 0,
            protocol_41: self.capability & CLIENT_PROTOCOL_41 != 0,
        }
    }

    /// Go `clientConn.initResultEncoder`: `@@character_set_results` as it is
    /// now.
    pub(crate) fn init_result_encoder(&self) -> ResultEncoder {
        ResultEncoder::new(self.ctx.as_ref().expect("an open session").result_charset().as_ref())
    }

    /// Go `clientConn.userForErrorStats`: the client's user name need not
    /// exist before the login succeeds, so the errors before that count for
    /// the empty user.
    fn user_for_error_stats(&self) -> &str {
        if self.ctx.is_some() { &self.user } else { "" }
    }

    /// The warnings that Go `clientConn.flush` counts.
    pub(crate) fn increment_warnings(&self) {
        let Some(ctx) = &self.ctx else { return };
        for code in ctx.warning_codes() {
            tidb_errno::infoschema::increment_warning(code, self.user_for_error_stats(), &self.peer.host());
        }
    }

    /// Go `clientConn.flush`.
    pub(crate) fn flush(&mut self) -> Result<(), MysqlConnectionError> {
        let flushed = self.pkt.flush();
        self.increment_warnings();
        Ok(flushed?)
    }

    /// Go `clientConn.writeError`.
    fn write_error(&mut self, error: &MysqlConnectionError) -> Result<(), MysqlConnectionError> {
        let error = error.to_client_error();
        tidb_errno::infoschema::increment_error(error.code, self.user_for_error_stats(), &self.peer.host());
        self.pkt.write_packet(&error_payload(&error, self.capability & CLIENT_PROTOCOL_41 != 0))?;
        self.flush()
    }

    /// Go `clientConn.writeOK`.
    pub(crate) fn write_ok(&mut self) -> Result<(), MysqlConnectionError> {
        self.write_ok_with(crate::resultset::OK_HEADER, self.wire_status())?;
        self.flush()
    }

    /// Go `clientConn.writeOkWith`, without its flush: the session's rows,
    /// insert ID, warnings and message as they are now.
    fn write_ok_with(&mut self, header: u8, status: WireStatus) -> Result<(), MysqlConnectionError> {
        let ctx = self.ctx.as_ref().expect("an open session");
        let protocol_41 = self.capability & CLIENT_PROTOCOL_41 != 0;
        with_payload_buffer(|payload| {
            append_ok_like(
                payload,
                header,
                [ctx.affected_rows(), ctx.last_insert_id()],
                protocol_41.then(|| [status.bits(), ctx.warning_count()]),
                &ctx.statement_info(),
            );
            Ok(self.pkt.write_packet(payload)?)
        })
    }

    /// Go `clientConn.writeEOF`.
    pub(crate) fn write_eof(&mut self, status: WireStatus) -> Result<(), MysqlConnectionError> {
        if self.capability & CLIENT_DEPRECATE_EOF != 0 {
            return self.write_ok_with(crate::resultset::EOF_HEADER, status);
        }
        let mut payload = vec![crate::resultset::EOF_HEADER];
        if self.capability & CLIENT_PROTOCOL_41 != 0 {
            let warnings = self.ctx().warning_count();
            payload.extend_from_slice(&warnings.to_le_bytes());
            payload.extend_from_slice(&status.bits().to_le_bytes());
        }
        Ok(self.pkt.write_packet(&payload)?)
    }

    /// A packet of the login, sent at once.
    fn write_auth_packet(&mut self, payload: &[u8]) -> Result<(), PacketError> {
        self.pkt.write_packet(payload)?;
        self.pkt.flush()
    }

    /// Go `clientConn.handleHandshakeError`: a refused or broken handshake.
    fn handle_handshake_error(&mut self, error: &MysqlConnectionError) {
        use tidb_log::{Field, Value};
        let text = match error {
            MysqlConnectionError::Sql(error) => error.error_string(),
            error => error.to_string(),
        };
        self.on_extension_conn_event(tidb_extension::ConnEventTp::HandshakeRejected, Some(text));
        let remote_addr = Field::new("remote addr", Value::Str(self.peer.remote_addr()));
        match error {
            MysqlConnectionError::Packet(PacketError::EndOfStream) => self.logger.debug("EOF", &[remote_addr]),
            MysqlConnectionError::Sql(refused) if refused.code == tidb_errno::errcode::ErrConCount => {
                if let Err(error) = self.write_error(error) {
                    self.logger
                        .warn("error in writing errConCount", &[crate::zap_error(error), remote_addr]);
                }
            }
            _ => {
                tidb_metrics::server::HANDSHAKE_ERROR_TOTAL.inc();
                self.logger
                    .warn("Server.onConn handshake", &[error.log_field(), remote_addr]);
            }
        }
        self.close();
    }

    /// Go `clientConn.Close`: the connection leaves `s.clients` first, so a
    /// drain or `KillAllConnections` after its transport closed no longer
    /// reaches it; then the transport closes, before the statements and the
    /// session. Closing twice does nothing more.
    fn close(&mut self) {
        drop(self.client_registration.take());
        tidb_metrics::ddl_ingest_collector::ddl_clear_temp_index_write(self.connection_id);
        self.close.request();
        self.stmts = PreparedStatementRegistry::default();
        self.ctx = None;
    }

    /// Go `clientConn.handleChangeUser`: the new account authenticates over
    /// the command codec and its session replaces the connection's; after an
    /// error the old one stays.
    fn handle_change_user(&mut self, data: &[u8]) -> Result<(), MysqlConnectionError> {
        use tidb_server_internal_util::parse_null_term_string;
        let (user, data) = parse_null_term_string(data);
        let Some((&pass_len, data)) = data.split_first() else {
            return Err(malformed_packet().into());
        };
        let pass_len = usize::from(pass_len);
        if pass_len > data.len() {
            return Err(malformed_packet().into());
        }
        let (pass, data) = data.split_at(pass_len);
        let (dbname, mut data) = parse_null_term_string(data);
        let mut resp = AuthResponse {
            auth: pass.to_vec(),
            auth_plugin: String::new(),
            plugin_auth: self.capability & CLIENT_PLUGIN_AUTH != 0,
        };
        if !data.is_empty() {
            // skip character set
            if self.capability & CLIENT_PROTOCOL_41 != 0 && data.len() >= 2 {
                data = &data[2..];
            }
            if resp.plugin_auth && !data.is_empty() {
                resp.auth_plugin = String::from_utf8_lossy(parse_null_term_string(data).0).into_owned();
            }
        }
        let last_user = std::mem::replace(&mut self.user, String::from_utf8_lossy(user).into_owned());
        let last_dbname = std::mem::replace(&mut self.dbname, String::from_utf8_lossy(dbname).into_owned());
        let last_auth_plugin = self.auth_plugin.clone();
        let last_identity = self.identity.clone();
        let last_ctx = self.ctx.take();
        self.session_checked = false;
        if let Err(error) = self.change_user_session(resp) {
            if let Some(mut ctx) = self.ctx.take() {
                ctx.close_for_reset();
            }
            self.ctx = last_ctx;
            self.identity = last_identity;
            self.auth_plugin = last_auth_plugin;
            self.dbname = last_dbname;
            self.user = last_user;
            self.connect_info();
            return Err(error);
        }
        if let Some(mut ctx) = last_ctx {
            ctx.close_for_reset();
        }
        self.handle_common_connection_reset()
    }

    /// What `handleChangeUser` undoes after an error: the new account's
    /// session.
    fn change_user_session(&mut self, mut resp: AuthResponse) -> Result<(), MysqlConnectionError> {
        self.open_session()?;
        if let Some(val) = tidb_failpoint::eval("github.com/pingcap/tidb/pkg/server/ChangeUserAuthSwitch") {
            return Err(MysqlError::unknown(val.string()).into());
        }
        // Any answer at all counts here (Go `newpass != nil`), so an empty
        // switch response is an empty password.
        if let Some(new_pass) = self.check_auth_plugin(&mut resp)? {
            resp.auth = new_pass;
        }
        match resp.auth_plugin.as_str() {
            tidb_mysql::consts::AuthCachingSha2Password => resp.auth = self.auth_sha(&resp)?,
            tidb_mysql::consts::AuthTiDBSM3Password => resp.auth = self.auth_sm3(&resp)?,
            _ => {}
        }
        self.open_session_and_do_auth(&resp.auth, &resp.auth_plugin)
    }

    /// Go `clientConn.handleResetConnection`: a new session for the same user
    /// on the connection's database.
    fn handle_reset_connection(&mut self) -> Result<(), MysqlConnectionError> {
        // Go closes the session first and goes on, once refused, with one that
        // has no user, which no privilege check stops. The session stays as it
        // is here.
        let identity = self
            .identity
            .as_ref()
            .and_then(|identity| self.users.match_again(identity, &self.user, &self.peer.host()))
            .ok_or_else(|| MysqlError::unknown("Could not reset connection"))?;
        self.identity = Some(identity);
        if let Some(ctx) = &mut self.ctx {
            ctx.close_for_reset();
        }
        self.stmts = PreparedStatementRegistry::default();
        self.open_ctx()?;
        self.ctx.as_mut().expect("the new session").auth_without_verification();
        // The new session is the connection's before its database is selected:
        // when that is gone, the client still gets a clean one.
        if !self.dbname.is_empty() {
            let dbname = std::mem::take(&mut self.dbname);
            let (_, used) = self.use_db(&dbname);
            self.dbname = dbname;
            used?;
        }
        self.handle_common_connection_reset()
    }

    /// Go `clientConn.handleCommonConnectionReset`.
    fn handle_common_connection_reset(&mut self) -> Result<(), MysqlConnectionError> {
        self.stmts = PreparedStatementRegistry::default();
        self.on_extension_conn_event(tidb_extension::ConnEventTp::Reset, None);
        self.write_ok()
    }

    /// Go `clientConn.addConnMetrics`: a TLS connection that logged in counts
    /// its negotiated version and cipher.
    fn add_conn_metrics(&self) {
        if let Some(state) = &self.tls_conn_state {
            tidb_metrics::server::TLS_VERSION.with_label_values(&[&tidb_tls::version_name(state.version)]).inc();
            tidb_metrics::server::TLS_CIPHER
                .with_label_values(&[&tidb_tls::cipher_suite_name(state.cipher_suite)])
                .inc();
        }
    }

    /// Go `Server.onConn` past the greeting's `ConnConnected` event: the
    /// handshake, then the commands.
    fn serve(&mut self) -> Result<ConnectionReport, MysqlConnectionError> {
        self.handshake()?;
        let ctx = self.ctx.as_ref().expect("an authenticated connection has a session");
        log_connection_event(ctx, self.connection_id, &self.peer, self.tls_conn_state.as_ref(), "login_success");
        // Past the handshake, the connection counts against its account's
        // `max_user_connections` until it ends.
        let identity = self.identity.as_ref().expect("an authenticated connection has an account");
        let tracker = self.tracker;
        let _user_connection = match tracker.user_resource.enter(self.users, identity.username(), identity.host()) {
            Ok(user_connection) => user_connection,
            Err(error) => {
                self.logger.warn(
                    "failed to increase the count of connections",
                    &[
                        crate::zap_error(error.error_string()),
                        tidb_log::Field::new("remote addr", tidb_log::Value::Str(self.peer.remote_addr())),
                    ],
                );
                return Ok(self.report(ConnectionExit::SessionRejected));
            }
        };
        // The buffered command stream starts below compression and after TLS
        // can no longer consume raw bytes.
        self.pkt.start_read_loop().map_err(MysqlConnectionError::Io)?;
        let liveness = self.pkt.read_loop().liveness();
        self.connection_alive = Some(Arc::new(move || liveness.is_alive()));
        // Go `registerConn`.
        if self
            .client_registration
            .as_ref()
            .is_some_and(crate::sql_node::ActiveSocketRegistration::in_shutdown_mode)
        {
            tidb_logutil::bg_logger().info("close connection directly when shutting down", &[]);
            return Ok(self.report(ConnectionExit::ServerShutdown));
        }
        let _client = tracker.clients.register_conn();
        self.accepted = true;
        self.on_extension_conn_event(tidb_extension::ConnEventTp::HandshakeAccepted, None);
        self.run()
    }

    fn report(&self, exit: ConnectionExit) -> ConnectionReport {
        ConnectionReport { connection_id: self.connection_id, queries: self.queries, commands: self.commands, exit }
    }

    /// Go `clientConn.Run`: the client's commands, until the connection ends.
    fn run(&mut self) -> Result<ConnectionReport, MysqlConnectionError> {
        self.add_conn_metrics();
        // The last command, which a panic's log names.
        let mut command = Vec::new();
        let run = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| self.run_commands(&mut command)));
        match run {
            Ok(exit) => exit.map(|exit| self.report(exit)),
            Err(panic) => Err(self.handle_run_panic(&*panic, &command)),
        }
    }

    /// Go `clientConn.handleRunPanic`: the live session and the packet writer
    /// are still there to answer.
    #[cold]
    fn handle_run_panic(&mut self, panic: &(dyn std::any::Any + Send), command: &[u8]) -> MysqlConnectionError {
        let message = tidb_logutil::panic_text(panic);
        let last_sql = self.last_stmt_in_conn(command);
        self.logger.error(
            "connection running loop panic",
            &[
                tidb_log::Field::new("lastSQL", tidb_log::Value::Str(last_sql)),
                tidb_log::Field::new("err", tidb_log::Value::Str(message.clone())),
                crate::zap_stack(),
            ],
        );
        // An answer that does not reach the client leaves the panic the
        // connection's error.
        if let Err(error) = self.write_error(&MysqlError::unknown(message.clone()).into()) {
            tidb_logutil::terror_log(error);
        }
        MysqlConnectionError::Panicked(message)
    }

    /// The loop of Go `clientConn.Run`.
    fn run_commands(&mut self, command: &mut Vec<u8>) -> Result<ConnectionExit, MysqlConnectionError> {
        // Go's `parentCtx`: the connection's trace, which every command's
        // events and dump triggers go to.
        let parent_ctx = tidb_traceevent::recorded_context(&tikv_client::trace::TraceContext::new());
        let mut trace_ctx = trace_info_ctx(&parent_ctx, self.connection_id, self.ctx().session_alias());
        // Go's `SetReadDeadline` before every packet is bookkeeping, never a
        // system call. This one is, so it is made when `@@wait_timeout`
        // changed.
        let mut applied_read_timeout = None;
        loop {
            // Go resets the ctx's trace info when the session alias changed.
            let alias = self.ctx.as_ref().expect("an open session").session_alias();
            if trace_ctx.source_stmt().is_none_or(|source| source.session_alias != alias) {
                trace_ctx = trace_info_ctx(&parent_ctx, self.connection_id, alias);
            }
            // A KILL while the last command ran ends the connection here.
            if self.close.is_closed() {
                return Ok(ConnectionExit::Killed);
            }
            let ctx = self.ctx.as_mut().expect("an open session");
            let in_txn = session_in_txn(ctx);
            if let Some(registration) = &self.client_registration {
                // Close the connection between transactions when the server is
                // going to shut down.
                if !in_txn && registration.in_shutdown_mode() {
                    return Ok(ConnectionExit::ServerShutdown);
                }
                registration.begin_reading(in_txn, ctx.commit_wait_group());
            }
            // The client reads the last answer now: what its statement evicted
            // is released meanwhile.
            ctx.release_deferred_drops();
            let wait_timeout = ctx.wait_timeout();
            let read_timeout = (!wait_timeout.is_zero()).then_some(wait_timeout);
            if applied_read_timeout != Some(read_timeout) {
                self.pkt.read_loop().set_read_timeout(read_timeout);
                applied_read_timeout = Some(read_timeout);
            }
            // Go `clientConn.readPacket`: the session's `@@max_allowed_packet`.
            if let Some(limit) = ctx.max_allowed_packet() {
                self.pkt.set_max_allowed_packet(limit);
            }
            let start = Instant::now();
            let read = self.pkt.read_packet().map_err(MysqlConnectionError::from).and_then(|packet| {
                if packet.is_empty() { Err(malformed_packet().into()) } else { Ok(packet) }
            });
            match read {
                Ok(packet) => *command = packet,
                Err(error) => return self.handle_read_command_error(error, start, wait_timeout),
            }
            if let Some(registration) = &self.client_registration {
                registration.begin_dispatch();
                // A statement of the open transaction still runs; `BEGIN`
                // does not.
                if !in_txn && registration.in_shutdown_mode() {
                    return Ok(ConnectionExit::ServerShutdown);
                }
            }
            let start_time = Instant::now();
            let result = tidb_traceevent::run_recorded(&trace_ctx, || self.dispatch(command));
            if let Err(error) = &result {
                if let Some(exit) = self.handle_dispatch_error(command, start_time, error) {
                    return exit;
                }
            }
            self.add_query_metrics(command[0], start_time, result.is_err());
            self.pkt.reset_sequences();
        }
    }

    /// Go `clientConn.handleReadCommandError`: how the connection ends when
    /// its next command cannot be read.
    #[cold]
    fn handle_read_command_error(
        &mut self,
        error: MysqlConnectionError,
        start: Instant,
        wait_timeout: std::time::Duration,
    ) -> Result<ConnectionExit, MysqlConnectionError> {
        use std::io::ErrorKind;
        tidb_metrics::server::DISCONNECTION_TOTAL
            .with_label_values(&[crate::server_metrics::disconnect::BY_CLIENT_WITH_ERROR])
            .inc();
        // A KILL shuts the socket down to wake an idle connection, so the
        // error it causes, the clean end of the stream too, is that kill.
        if self.close.is_closed() {
            self.logger.info("read packet timeout because of killed connection", &[]);
            return Ok(ConnectionExit::Killed);
        }
        match &error {
            MysqlConnectionError::Packet(PacketError::EndOfStream) => return Ok(ConnectionExit::PeerClosed),
            MysqlConnectionError::Packet(PacketError::Io(io))
                if matches!(io.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut) =>
            {
                let gateway_conn_id = self
                    .attrs
                    .get(crate::standby_node::TIDB_GATEWAY_ATTRS_CONN_KEY)
                    .map_or("", String::as_str);
                crate::standby_node::set_normal_closed_conn(
                    &tidb_keyspace::get_keyspace_name_by_settings(),
                    gateway_conn_id,
                    "read packet timeout",
                );
                self.logger.info(
                    "read packet timeout, close this connection",
                    &[
                        tidb_log::Field::duration("idle", start.elapsed()),
                        tidb_log::Field::new("waitTimeout", tidb_log::Value::U64(wait_timeout.as_secs())),
                        crate::zap_error(io),
                    ],
                );
            }
            MysqlConnectionError::Packet(PacketError::PacketTooLarge { .. }) => {
                if let Err(error) = self.write_error(&error) {
                    tidb_logutil::terror_log(error);
                }
            }
            error => self
                .logger
                .warn("read packet failed, close this connection", &[crate::zap_error(error)]),
        }
        Err(error)
    }

    /// Go `clientConn.handleDispatchError`: tells the client of a command's
    /// error, or returns how the connection ends.
    #[cold]
    fn handle_dispatch_error(
        &mut self,
        command: &[u8],
        start_time: Instant,
        error: &MysqlConnectionError,
    ) -> Option<Result<ConnectionExit, MysqlConnectionError>> {
        use crate::server_metrics::disconnect;
        let disconnected = |kind| tidb_metrics::server::DISCONNECTION_TOTAL.with_label_values(&[kind]).inc();
        if matches!(error.cause(), MysqlConnectionError::Packet(PacketError::EndOfStream)) {
            self.add_query_metrics(command[0], start_time, false);
            disconnected(disconnect::NORMAL);
            let quit = command[0] == consts::ComQuit;
            return Some(Ok(if quit { ConnectionExit::Quit } else { ConnectionExit::PeerClosed }));
        }
        let cause = error.to_client_error();
        if cause.is_result_undetermined() {
            self.logger
                .warn("result undetermined, close this connection", &[crate::zap_error(error)]);
            disconnected(disconnect::UNDETERMINED);
            return Some(Err(MysqlConnectionError::ResultUndetermined(cause.message)));
        }
        if cause.identity == Some(tidb_terror::ERR_CRITICAL.identity()) {
            tidb_metrics::server::CRITICAL_ERROR_TOTAL.inc();
            self.logger.fatal("critical error, stop the server", &[crate::zap_error(error)]);
        }
        let label = tidb_metrics::server::execute_error_to_label(cause.identity);
        let ctx = self.ctx();
        let resource_group = ctx.metrics_resource_group();
        ctx.with_statement_metrics(&mut |dbs, _| {
            for db in dbs {
                tidb_metrics::server::EXECUTE_ERROR_TOTAL
                    .with_label_values(&[&*label, &*db, resource_group])
                    .inc();
            }
        });
        self.log_dispatch_error(command, error, cause.identity);
        if let Err(error) = self.write_error(error) {
            tidb_logutil::terror_log(error);
        }
        None
    }

    /// The log of Go `handleDispatchError`: NOWAIT's expected refusal and the
    /// MySQL client's `select $$` probe at debug level, any other error as a
    /// warning.
    fn log_dispatch_error(
        &mut self,
        command: &[u8],
        error: &MysqlConnectionError,
        identity: Option<tidb_terror::TerrorIdentity>,
    ) {
        use tidb_log::{Field, Value};
        // Go `logutil.Logger(ctx)`.
        let alias = self.ctx.as_ref().expect("an open session").session_alias();
        let logger = tidb_logutil::with_session_alias(&self.logger, alias);
        if identity == Some(tidb_kv::tikv_errors::ERR_LOCK_ACQUIRE_FAIL_AND_NO_WAIT_SET.identity()) {
            logger.debug("Expected error for FOR UPDATE NOWAIT", &[crate::zap_error(error)]);
            return;
        }
        let sql = self.last_stmt_in_conn(command);
        if sql == "select $$" {
            logger.debug("command dispatched failed for `select $$`, this is expected", &[]);
            return;
        }
        let status = self.wire_status().bits();
        // Go `clientConn.String`, whose collation is the handshake's.
        let conn_info = format!(
            "id:{}, addr:{} status:{status:b}, collation:{}, user:{}",
            self.connection_id,
            self.peer.remote_addr(),
            tidb_mysql::charset::collation_name(u16::from(self.collation)).unwrap_or_default(),
            self.user,
        );
        let status = format!(
            "inTxn:{}, autocommit:{}",
            u8::from(status & tidb_variable::wire_status::SERVER_STATUS_IN_TRANS != 0),
            u8::from(status & tidb_variable::wire_status::SERVER_STATUS_AUTOCOMMIT != 0),
        );
        // A session-less engine (the protocol tests' fakes) has no redaction
        // and no transaction.
        let session = self.ctx().migration_session();
        let session = session.as_deref();
        let error = error.to_string();
        logger.warn(
            "command dispatched failed",
            &[
                Field::new("connInfo", Value::Str(conn_info)),
                Field::new("command", Value::Str(command_name(command[0]).unwrap_or_default().to_owned())),
                Field::new("status", Value::Str(status)),
                Field::new("sql", Value::Str(sql)),
                Field::new(
                    "txn_mode",
                    Value::Str(session.map_or_else(|| "OPTIMISTIC".to_owned(), |session| session.get_readable_txn_mode())),
                ),
                Field::new(
                    "timestamp",
                    Value::U64(session.map_or(0, |session| session.dispatch_failure_timestamp())),
                ),
                Field::new(
                    "err",
                    Value::Str(session.map_or_else(|| error.clone(), |session| session.err_str_for_log(&error, identity))),
                ),
            ],
        );
    }

    /// Go `getLastStmtInConn.String`.
    fn last_stmt_in_conn(&mut self, command: &[u8]) -> String {
        let Some((&code, data)) = command.split_first() else {
            return String::new();
        };
        let text = || String::from_utf8_lossy(data).into_owned();
        match code {
            consts::ComInitDB => format!("Use {}", text()),
            consts::ComFieldList => format!("ListFields {}", text()),
            consts::ComQuery | consts::ComStmtPrepare => match self.ctx().migration_session() {
                Some(session) => session.dispatch_failure_sql(&text()),
                None => tidb_variable::slow_log::query_replacer(&text()),
            },
            consts::ComStmtExecute | consts::ComStmtFetch => {
                let sql = self.prepared_stmt_2_string(statement_id(data));
                match self.ctx().migration_session() {
                    Some(session) => session.format_sql(&sql),
                    None => tidb_variable::slow_log::query_replacer(&sql),
                }
            }
            consts::ComStmtClose | consts::ComStmtReset => {
                format!("{} {}", command_name(code).unwrap_or_default(), statement_id(data))
            }
            _ => command_name(code).map_or_else(text, str::to_owned),
        }
    }

    /// Go `clientConn.addQueryMetrics`.
    fn add_query_metrics(&mut self, code: u8, start_time: Instant, failed: bool) {
        // Go `sessionctx.LastExecuteDDL`: the last statement that ran, in this
        // command or before it, was a DDL.
        if code == consts::ComQuery && self.last_execute_ddl {
            return;
        }
        let cost = start_time.elapsed();
        let ctx = self.ctx.as_mut().expect("an open session");
        ctx.finish_execute_stmt(cost);
        let metrics = crate::query_metrics::CommandMetrics {
            code,
            resource_group: ctx.metrics_resource_group(),
            statement_resource_group: ctx.metrics_statement_resource_group(),
            sql_type: self.sql_type,
            query_sql_type: self.query_sql_type,
            multi_statement: self.multi_statement,
            failed,
            cost,
        };
        metrics.count();
        ctx.with_statement_metrics(&mut |dbs, details| metrics.observe(dbs, details));
    }

    /// Go `clientConn.dispatch`: runs one command. The answer to its error is
    /// the caller's.
    fn dispatch(&mut self, command: &[u8]) -> Result<(), MysqlConnectionError> {
        self.query_sql_type = QuerySqlType::Other;
        observe_conn_idle(session_in_txn(self.ctx()), self.last_active.elapsed());
        let _query_cancellation = self.ctx().query_cancellation().map(|active| self.cancellation.install(active));
        let tracker = self.tracker;
        let token = tracker.command_limiter.acquire();
        let raw_labels = attach_dispatch_labels(
            self.ctx.as_mut().expect("an open session"),
            self.connection_id,
            command,
            &self.stmts,
        );
        let result = self.dispatch_command(command[0], &command[1..]);
        if let Some(raw_labels) = raw_labels {
            tidb_cpuprofile::labels::set_goroutine_labels(raw_labels);
        }
        // Go `SessionVars.SetResourceGroupName` moves the connection's gauge.
        if let Some(ctx) = &self.ctx {
            crate::query_metrics::note_resource_group(ctx.metrics_resource_group());
        }
        drop(token);
        self.last_active = Instant::now();
        if let Some(controller) = crate::standby_node::server_standby_controller() {
            controller.on_conn_active();
        }
        result
    }

    fn dispatch_command(&mut self, code: u8, data: &[u8]) -> Result<(), MysqlConnectionError> {
        match code {
            consts::ComStmtExecute => self.handle_stmt_execute(data),
            consts::ComQuery => {
                self.commands.text_query_commands += 1;
                let sql = decode_client_sql(trim_nul(data), self.ctx().input_charset().as_ref());
                self.handle_query(&sql)
            }
            _ => self.dispatch_other_command(code, data),
        }
    }

    /// The commands of Go `clientConn.dispatch` that are seldom sent.
    #[cold]
    #[inline(never)]
    fn dispatch_other_command(&mut self, code: u8, data: &[u8]) -> Result<(), MysqlConnectionError> {
        match code {
            consts::ComQuit => {
                let ctx = self.ctx.as_ref().expect("an open session");
                log_connection_event(ctx, self.connection_id, &self.peer, self.tls_conn_state.as_ref(), "logout");
                Err(PacketError::EndOfStream.into())
            }
            // The `mysql` client sends `USE db` as this command.
            consts::ComInitDB => {
                let db = String::from_utf8_lossy(data);
                let (node, used) = self.use_db(&db);
                let text = if node.is_some() { format!("use `{db}`") } else { String::new() };
                let error = used.as_ref().err().map(ToString::to_string);
                self.ctx().on_extension_stmt_end(false, &text, node.as_ref(), None, error.as_deref());
                used?;
                self.write_ok()
            }
            consts::ComFieldList => self.handle_field_list(data),
            consts::ComRefresh => self.handle_refresh(data),
            consts::ComShutdown => {
                self.handle_query("SHUTDOWN")?;
                self.write_ok()
            }
            consts::ComStatistics => self.write_stats(),
            consts::ComPing => {
                if self
                    .client_registration
                    .as_ref()
                    .is_some_and(crate::sql_node::ActiveSocketRegistration::is_shutting_down)
                {
                    let shutdown = tidb_server_err::ERR_SERVER_SHUTDOWN.gen_with_stack_by_args(&[]);
                    return Err(MysqlError::from_terror(&shutdown).into());
                }
                self.write_ok()
            }
            consts::ComChangeUser => self.handle_change_user(data),
            consts::ComStmtPrepare => self.handle_stmt_prepare(trim_nul(data)),
            consts::ComStmtClose => {
                self.handle_stmt_close(data);
                Ok(())
            }
            consts::ComStmtSendLongData => self.handle_stmt_send_long_data(data),
            consts::ComStmtReset => self.handle_stmt_reset(data),
            consts::ComSetOption => self.handle_set_option(data),
            consts::ComStmtFetch => self.handle_stmt_fetch(data),
            consts::ComResetConnection => self.handle_reset_connection(),
            _ => Err(unknown_command_error(code).into()),
        }
    }

    /// Go `clientConn.writeStats`: a raw line, which `mysqladmin status`
    /// prints. Only the uptime is counted; Go sends the zeros too.
    fn write_stats(&mut self) -> Result<(), MysqlConnectionError> {
        let uptime = tidb_goruntime::time::unix_now()
            .saturating_sub(crate::real_tikv_node::server_start_unix_timestamp())
            .max(0);
        let line = format!(
            "Uptime: {uptime}  Threads: 0  Questions: 0  Slow queries: 0  Opens: 0  Flush tables: 0  \
             Open tables: 0  Queries per second avg: 0.000"
        );
        self.pkt.write_packet(line.as_bytes())?;
        self.flush()
    }

    /// Go `clientConn.handleRefresh`: 0x01 flushes the privileges, whose OK
    /// comes before the command's own; the other targets do nothing.
    fn handle_refresh(&mut self, data: &[u8]) -> Result<(), MysqlConnectionError> {
        if *data.first().ok_or_else(malformed_packet)? == 0x01 {
            self.handle_query("FLUSH PRIVILEGES")?;
        }
        self.write_ok()
    }

    /// Go `clientConn.useDB`: also the statement, for the extensions.
    fn use_db(&mut self, db: &str) -> (Option<Stmt>, Result<(), MysqlConnectionError>) {
        let sql = format!("use `{db}`");
        let ctx = self.ctx.as_mut().expect("an open session");
        let (text, stmt) = match ctx.parse(&sql) {
            Ok(stmts) => stmts.into_iter().next().expect("a USE statement"),
            Err(error) => return (None, Err(error.into())),
        };
        let used = ctx
            .begin_parsed_statement(&text, &stmt)
            .and_then(|()| ctx.execute_stmt(&text, &stmt).map(drop));
        ctx.finish_multi_statements();
        if used.is_ok() {
            db.clone_into(&mut self.dbname);
        }
        (Some(stmt), used.map_err(Into::into))
    }

    /// Go `clientConn.handleQuery`: the text parses as a whole, and its
    /// statements run in order until one fails.
    #[inline(never)] // a frame of its own under the command loop
    fn handle_query(&mut self, sql: &str) -> Result<(), MysqlConnectionError> {
        let ctx = self.ctx.as_mut().expect("an open session");
        let parsed = ctx.parse(sql);
        self.multi_statement = ctx.in_multi_stmts();
        let stmts = match parsed {
            Ok(stmts) => stmts,
            Err(error) => {
                // Go `onExtensionSQLParseFailed`.
                ctx.on_extension_stmt_end(false, sql, None, None, Some(&error.error_string()));
                return Err(error.into());
            }
        };
        let Some(last) = stmts.len().checked_sub(1) else {
            self.write_ok()?;
            self.queries += 1;
            return Ok(());
        };
        if last > 0 {
            ctx.check_multi_statement_mode(self.capability & CLIENT_MULTI_STATEMENTS != 0)?;
            // The prefetch can wait for pessimistic locks before any
            // statement runs, so it has a liveness probe of its own.
            let connection_alive = self.set_sql_killer_connection_alive();
            let ctx = self.ctx();
            if let Err(error) = ctx.prefetch_point_plan_keys(&stmts, sql) {
                for (text, stmt) in &stmts {
                    ctx.on_extension_stmt_end(false, text, Some(stmt), None, Some(&error.error_string()));
                }
                ctx.set_point_plan_value(None);
                ctx.finish_multi_statements();
                return Err(error.into());
            }
            drop(connection_alive);
            // The number of statements that one text carried.
            tidb_metrics::server::MULTI_QUERY_NUM.observe(stmts.len() as f64);
        } else {
            self.query_sql_type = query_sql_type(ctx, &stmts[0].1);
        }
        let mut result = Ok(());
        for (index, (text, stmt)) in stmts.iter().enumerate() {
            if last > 0 {
                self.ctx().set_point_plan_value(Some(index));
            }
            let expired_task_id = self.ctx().stmt_ctx_task_id();
            let mut rerun = false;
            result = self.run_stmt_with_retry(|cc, tiflash_error| {
                cc.handle_stmt(text, stmt, index == last, std::mem::replace(&mut rerun, true), tiflash_error)
            });
            if self.events.extensions.has_stmt_event_listeners() {
                let error = result.as_ref().err().map(ToString::to_string);
                let ctx = self.ctx();
                let valid = ctx.stmt_ctx_task_id() != expired_task_id;
                ctx.on_extension_stmt_end(valid, text, Some(stmt), None, error.as_deref());
            }
            if result.is_err() {
                break;
            }
        }
        let ctx = self.ctx();
        if last > 0 {
            ctx.set_point_plan_value(None);
        }
        ctx.finish_multi_statements();
        result
    }

    /// Go `clientConn.handleStmt`: one attempt at a statement of the text
    /// protocol, and whether another may follow its error. `last` is false
    /// for a statement that others follow.
    #[inline(never)] // the retry's closure holds none of it
    fn handle_stmt(
        &mut self,
        sql: &str,
        stmt: &Stmt,
        last: bool,
        rerun: bool,
        tiflash_error: Option<&MysqlError>,
    ) -> (StmtRetrySafety, Result<(), MysqlConnectionError>) {
        // `LOAD DATA LOCAL` may ask the client for a file even when it fails,
        // so no attempt at it is repeated.
        let local_file =
            matches!(stmt, Stmt::Dml(dml) if matches!(&**dml, DmlStmt::LoadData(load) if load.local));
        if local_file && self.capability & CLIENT_LOCAL_FILES == 0 {
            return (StmtRetrySafety::Unsafe, Err(not_allowed_command().into()));
        }
        let safety = if local_file { StmtRetrySafety::Unsafe } else { StmtRetrySafety::Safe };
        let ctx = self.ctx.as_mut().expect("an open session");
        if rerun {
            ctx.reopen_statement_boundary(tiflash_error);
        } else {
            if let Err(error) = ctx.begin_parsed_statement(sql, stmt) {
                return (safety, Err(error.into()));
            }
            if let Err(error) = self.stmts.session_states_handler(ctx, stmt) {
                ctx.record_parse_failure(&error);
                return (safety, Err(error.into()));
            }
        }
        self.sql_type = stmt.label();
        let _connection_alive = ctx
            .should_install_connection_alive(stmt)
            .then(|| self.set_sql_killer_connection_alive())
            .flatten();
        let more_results = if last { 0 } else { SERVER_STATUS_MORE_RESULTS_EXISTS };
        let (encoder, framing) = (self.init_result_encoder(), self.framing());
        let ctx = self.ctx.as_mut().expect("an open session");
        let executed = match ctx.execute_stmt(sql, stmt) {
            Ok(Some(mut result)) => {
                let options = framing.result_set_with_output(
                    result.wire_status().with(more_results),
                    result.warning_count(),
                    result.affected_rows(),
                    result.last_insert_id(),
                    result.info().to_vec(),
                    encoder,
                );
                Ok(Some(write_result_set(result.source(), &mut self.pkt.output, options, false)))
            }
            Ok(None) => Ok(None),
            Err(error) => Err(error),
        };
        // Go `runStmt` notes what ran. A statement that did not compile is
        // none, and has no type.
        if executed.is_err() && ctx.compile_failed() {
            self.sql_type = "general";
        } else {
            self.last_execute_ddl = matches!(stmt, Stmt::Ddl(_));
        }
        match executed {
            Err(error) => (safety, Err(error.into())),
            Ok(Some(Ok(()))) => {
                self.increment_warnings();
                self.queries += 1;
                (StmtRetrySafety::Unsafe, Ok(()))
            }
            Ok(Some(Err(ResultSetWriteError { cause, retryable }))) => {
                (if retryable { safety } else { StmtRetrySafety::Unsafe }, Err(cause.into()))
            }
            Ok(None) => (StmtRetrySafety::Unsafe, self.handle_file_trans_in_conn(more_results)),
        }
    }

    /// Go `clientConn.handleFileTransInConn`: serves the client's file that
    /// the statement asked for, if any, and then answers OK.
    fn handle_file_trans_in_conn(&mut self, more_results: u16) -> Result<(), MysqlConnectionError> {
        let ctx = self.ctx.as_mut().expect("an open session");
        if ctx.take_local_infile_request().is_some() {
            if self.capability & CLIENT_LOCAL_FILES == 0 {
                return Err(ctx.refuse_local_infile(not_allowed_command()).into());
            }
            finish_local_infile_over_connection(ctx, &mut self.pkt)??;
        }
        self.write_ok_with(crate::resultset::OK_HEADER, self.wire_status().with(more_results))?;
        self.flush()?;
        self.queries += 1;
        Ok(())
    }

    /// Go `clientConn.handleFieldList`.
    fn handle_field_list(&mut self, data: &[u8]) -> Result<(), MysqlConnectionError> {
        let table = data.split(|byte| *byte == 0).next().unwrap_or_default();
        let columns = self.ctx().field_list(&String::from_utf8_lossy(table))?;
        let encoder = self.init_result_encoder();
        let mut packet = Vec::new();
        for column in &columns {
            packet.clear();
            column.dump_with_default(&mut packet, &encoder);
            self.pkt.write_packet(&packet)?;
        }
        self.write_eof(self.wire_status())?;
        self.flush()
    }

}

impl<F: QuerySessionFactory> Drop for ClientConn<'_, F> {
    fn drop(&mut self) {
        self.close();
    }
}

/// Go `bytes.Trim(data, "\x00")`.
fn trim_nuls(data: &[u8]) -> &[u8] {
    let start = data.iter().position(|byte| *byte != 0).unwrap_or(data.len());
    let end = data.iter().rposition(|byte| *byte != 0).map_or(start, |last| last + 1);
    &data[start..end]
}

/// The one trailing NUL that some clients end a statement with, which Go
/// `dispatch` drops (issues 1989 and 39132).
fn trim_nul(data: &[u8]) -> &[u8] {
    data.strip_suffix(&[0]).unwrap_or(data)
}

/// Go `servererr.ErrNotAllowedCommand`.
fn not_allowed_command() -> MysqlError {
    MysqlError::from_terror(&tidb_server_err::ERR_NOT_ALLOWED_COMMAND.gen_with_stack_by_args(&[]))
}

/// Go `mysql.ErrMalformPacket`, a plain error.
pub(crate) fn malformed_packet() -> MysqlError {
    MysqlError::unknown(tidb_mysql::errors::ERR_MALFORM_PACKET)
}

/// Go `servererr.ErrNotSupportedAuthMode`.
fn not_supported_auth_mode() -> MysqlError {
    MysqlError::from_terror(&tidb_server_err::ERR_NOT_SUPPORTED_AUTH_MODE)
}

/// Go `servererr.ErrSecureTransportRequired`.
fn secure_transport_required() -> MysqlError {
    MysqlError::from_terror(&tidb_server_err::ERR_SECURE_TRANSPORT_REQUIRED)
}

/// Go writes parser failures through the ordinary error boundary: a malformed
/// packet is 1105 `malform packet error`, while the hard limit on connection
/// attributes keeps its own text.
fn handshake_response_error(error: crate::handshake::HandshakeError) -> MysqlConnectionError {
    let message = error.client_error_message().into_owned();
    tidb_logutil::terror_log(&message);
    MysqlError::unknown(message).into()
}

/// Go `Server.onConn`.
pub(crate) fn serve_mysql_connection_with_runtime<F: QuerySessionFactory>(
    stream: ClientSocket,
    peer_addr: PeerAddress,
    cancellation: ConnectionCancellation,
    factory: &F,
    users: &ConfiguredUserStore,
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
    let connection_id = lease.id();
    let standby_controller = crate::standby_node::server_standby_controller();
    if let Some(controller) = &standby_controller {
        controller.on_conn_active();
    }
    // Go `server.go:591`, once a connection is accepted.
    tidb_logutil::bg_logger().debug("accept new connection success", &[]);
    let shutdown = cancellation.clone();
    let mut cc = ClientConn::new(stream, peer_addr, connection_id, cancellation, factory, users, tracker, runtime)?;
    // Go `server.go:303` + `conn.go:435-439`: the connection gauge enters
    // under the default label and leaves under the session's last group.
    crate::query_metrics::note_connection_start();
    cc.on_extension_conn_event(tidb_extension::ConnEventTp::Connected, None);
    // Keep worker containment for setup or cleanup panics. `run` owns its own
    // recovery while the live session and framed writer still exist.
    let mut result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| cc.serve())).unwrap_or_else(|payload| {
        Err(MysqlConnectionError::Panicked(connection_panic_message(payload, connection_id)))
    });
    if matches!(result, Err(MysqlConnectionError::Panicked(_))) {
        tidb_metrics::server::PANIC_TOTAL.with_label_values(&["session"]).inc();
    }
    if !cc.handshaken {
        if let Err(error) = &result {
            cc.handle_handshake_error(error);
        }
        // The client has its answer.
        if matches!(result, Err(MysqlConnectionError::Sql(_))) {
            result = Ok(cc.report(cc.refused_as));
        }
    }
    // The last event still tells of the session.
    if let Some(info) = cc.ctx.as_ref().and_then(QuerySession::extension_connection_event_info) {
        cc.events.info = info;
    }
    cc.close();
    cc.on_extension_conn_event(tidb_extension::ConnEventTp::Disconnected, None);
    let handshaken = cc.handshaken;
    drop(cc);
    if result.is_err() && !shutdown.is_cancelled() {
        lease.mark_failed();
    }
    drop(lease);
    crate::query_metrics::note_connection_end();
    if handshaken {
        tidb_logutil::with_conn_id(&tidb_logutil::bg_logger(), connection_id).debug("connection closed", &[]);
    }
    result
}

/// The connection's liveness callback (Go `clientConn.isConnectionAlive`),
/// called from SQLKiller checkpoints on any thread.
type ConnectionAliveFn = Arc<dyn Fn() -> bool + Send + Sync>;

/// Clears the statement's liveness probe when the statement ends (Go's
/// `clearConnectionAlive`).
pub(crate) struct ConnectionAliveGuard {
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
impl<F: QuerySessionFactory> ClientConn<'_, F> {
    pub(crate) fn set_sql_killer_connection_alive(&self) -> Option<ConnectionAliveGuard> {
        let killer = self.ctx.as_ref()?.sql_killer()?;
        let registration = killer.set_is_connection_alive(Arc::clone(self.connection_alive.as_ref()?));
        Some(ConnectionAliveGuard { killer, registration: Some(registration) })
    }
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
            session.pprof_label_sql(&prepared.prepared_stmt_2_string_no_args(statement_id(data)), true)
        }
        _ => String::new(),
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
/// `postprocessLoadDataLocal`): the statement's result, unless the connection
/// broke.
fn finish_local_infile_over_connection<S: QuerySession>(
    engine: &mut S,
    pkt: &mut PacketIo,
) -> Result<Result<(), MysqlError>, PacketError> {
    tidb_goruntime::thread::scope(|scope| {
        let (requests, asked) = tidb_goruntime::chan::unbounded::<FileRequest>();
        let files = scope.spawn(move || -> Result<(), PacketError> {
            while let Ok(FileRequest { path, packets }) = asked.recv() {
                send_file_from_connection(pkt, &path, &packets)?;
            }
            Ok(())
        });
        // The session only borrows the builder: this drops it, which ends
        // the goroutine, also when the statement panics.
        let finished = engine.finish_local_infile(Arc::new(ConnectionFileBuilder { requests }));
        match files.join() {
            Ok(files) => files.map(|()| finished),
            Err(panic) => std::panic::resume_unwind(panic),
        }
    })
}

/// Requests one file and pipes the client's packets into `packets`. A
/// statement that stops reading leaves the rest to be drained, so the
/// connection stays in step with the client.
fn send_file_from_connection(
    pkt: &mut PacketIo,
    path: &str,
    packets: &tidb_goruntime::chan::Sender<std::io::Result<Vec<u8>>>,
) -> Result<(), PacketError> {
    let mut request = Vec::with_capacity(path.len() + 1);
    request.push(consts::LocalInFileHeader);
    request.extend_from_slice(path.as_bytes());
    pkt.write_packet(&request)?;
    pkt.flush()?;
    let mut wanted = true;
    loop {
        let packet = pkt.read_packet().inspect_err(|error| {
            // The statement must not take a cut file for a whole one.
            let _ = packets.send(Err(std::io::Error::other(error.to_string())));
        })?;
        if packet.is_empty() {
            return Ok(());
        }
        wanted = wanted && packets.send(Ok(packet)).is_ok();
    }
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

/// How long the connection sat idle before a command, by whether a
/// transaction was open.
fn observe_conn_idle(in_txn: bool, idle: std::time::Duration) {
    use tikv_client::metrics::ShardedHistogram;
    static CONN_IDLE_DURATION: std::sync::LazyLock<[ShardedHistogram; 2]> = std::sync::LazyLock::new(|| {
        ["0", "1"].map(|in_txn| tidb_metrics::server::CONN_IDLE_DURATION.with_label_values(&[in_txn]))
    });
    CONN_IDLE_DURATION[usize::from(in_txn)].observe(idle.as_secs_f64());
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
mod dispatch_tests {
    use super::*;
    use crate::sql_node::QueryResult;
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
}

#[cfg(test)]
mod check_auth_plugin_tests {
    use tidb_session::domain::peer_address::PeerAddress;
    use tidb_privilege::{
        encode_password_for_plugin, PluginCredential,
    };

    use super::{auth_plugin_decision, AuthPluginDecision, AuthPluginRefusal};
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
        let decision = auth_plugin_decision(
            server_plugin,
            &mut client_plugin,
            plugin_auth,
            users,
            user,
            &peer,
        );
        (decision, client_plugin)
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
            super::match_identity_with_variants(&users, &policy, &mut user, "localhost").map(|()| user)
        };
        assert_eq!(login("test_user").unwrap(), "SYSTEM.test_user");
        assert_eq!(login("keao.yang").unwrap(), "SYSTEM.keao.yang");
        assert_eq!(login("SYSTEM.test_user").unwrap(), "SYSTEM.test_user");
        assert_eq!(login("nobody").unwrap(), "nobody");
        assert_eq!(
            login("OTHER.test_user").unwrap_err().code,
            tidb_server_err::ERR_USER_PREFIX_MISMATCH.code().value() as u16
        );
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

/// Go `handleAuthPlugin`'s registered and built-in plugins; it warns of any
/// other, `tidb_auth_token` too.
fn is_known_auth_plugin(plugin: &str, extensions: &tidb_extension::SessionExtensions) -> bool {
    use tidb_mysql::consts::*;
    [
        AuthCachingSha2Password,
        AuthTiDBSM3Password,
        AuthNativePassword,
        AuthSocket,
        AuthTiDBSessionToken,
        AuthMySQLClearPassword,
        AuthLDAPSASL,
        AuthLDAPSimple,
    ]
    .contains(&plugin)
        || extensions.get_auth_plugin(plugin).is_some()
}

/// Go `clientConn.connectInfo` / `onExtensionConnEvent`.
pub(crate) struct ConnectionExtensions {
    pub(crate) extensions: tidb_extension::SessionExtensions,
    info: tidb_extension::ConnEventInfo,
}
impl ConnectionExtensions {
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
