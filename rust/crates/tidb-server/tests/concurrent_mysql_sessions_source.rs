// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.

#![allow(missing_docs)]

use crate::result_rows::bigint;
use tidb_chunk::chunk::Chunk;
use tidb_executor::adapter::{ResultFieldMetadata, ResultFieldTypeMetadata};
use std::net::TcpStream;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use tidb_goruntime::sync::Barrier;
use tidb_goruntime::sync::{Condvar, Mutex};
use std::time::{Duration, Instant};

use sha1::{Digest, Sha1};
use tidb_datatype::FieldTypeCode;
use tidb_mysql::consts::{
    ClientConnectAtts, ClientDeprecateEOF, ClientLocalFiles, ClientPluginAuth, ClientProtocol41,
    ClientSecureConnection,
};
use tidb_protocol::PacketReader;
use tidb_protocol::PacketWriter;
use tidb_mysql::consts::ComPing;
use tidb_mysql::consts::ComQuery;
use tidb_mysql::consts::ComQuit;
use tidb_protocol::DEFAULT_MAX_ALLOWED_PACKET;
use tidb_server::{ActiveQueryCancellation, ConcurrentSqlNode, ConfiguredUserStore, ConnectionCancellation, NodeConfig, QueryCancellationLease, QueryResult, QuerySession, QuerySessionFactory, ResultSetSource, SessionContext};
use tidb_terror::MysqlError;
use tidb_globalconn::{parse_conn_id, Gcid};


struct Session;

impl QuerySession for Session {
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
        unreachable!("these sessions only log in; Go's login issues no statement")
    }

    fn set_collation(&mut self, collation_id: u8) -> Result<(), MysqlError> {
        // Go TiDBDriver.OpenCtx installs the handshake collation (46,
        // utf8mb4_bin) directly, before commands.
        assert_eq!(collation_id, 46);
        Ok(())
    }
}

struct BarrierFactory {
    barrier: Arc<Barrier>,
    contexts: Mutex<Vec<SessionContext>>,
    opening: AtomicUsize,
    max_opening: AtomicUsize,
}

impl QuerySessionFactory for BarrierFactory {
    type Session = Session;

    fn open_session(&self, context: SessionContext) -> Result<Self::Session, MysqlError> {
        self.contexts.lock().unwrap().push(context);
        let opening = self.opening.fetch_add(1, Ordering::AcqRel) + 1;
        self.max_opening.fetch_max(opening, Ordering::AcqRel);
        self.barrier.wait();
        self.opening.fetch_sub(1, Ordering::AcqRel);
        Ok(Session)
    }
}

fn config() -> NodeConfig {
    config_with_token_limit("1000")
}

fn config_with_token_limit(limit: &str) -> NodeConfig {
    let mut config = tidb_server::parse_node_config([
        "tidb-server",
        "--store",
        "tikv",
        "--path",
        "127.0.0.1:2379",
        "-P",
        "0",
        // Go's server tests clear `cfg.Socket`; every node here binds port 0.
        "--socket",
        "",
        "--token-limit",
        limit,
    ])
    .unwrap();
    // Go `cfg.Instance.MaxConnections`.
    config.max_connections = 3;
    config
}

fn users() -> ConfiguredUserStore {
    ConfiguredUserStore::parse(
        "alice\t%\tmysql_native_password\t*14E65567ABDB5135D0CFD9A70B3032C179A49EE7\n",
    )
    .unwrap()
}

fn write_packet(stream: &mut TcpStream, sequence: u8, payload: &[u8]) {
    let mut writer = PacketWriter::with_sequence(stream, sequence);
    writer.write_packet(payload).unwrap();
    writer.flush().unwrap();
}

fn handshake_fields(initial: &[u8]) -> (u32, [u8; 20]) {
    assert_eq!(initial[0], 10);
    let version_end = initial[1..]
        .iter()
        .position(|byte| *byte == 0)
        .map(|offset| offset + 1)
        .unwrap();
    let connection = version_end + 1;
    let connection_id = u32::from_le_bytes(initial[connection..connection + 4].try_into().unwrap());
    let first = connection + 4;
    let second = first + 8 + 1 + 2 + 1 + 2 + 2 + 1 + 10;
    let mut salt = [0; 20];
    salt[..8].copy_from_slice(&initial[first..first + 8]);
    salt[8..].copy_from_slice(&initial[second..second + 12]);
    (connection_id, salt)
}

fn native_response(password: &[u8], salt: &[u8]) -> [u8; 20] {
    let stage_one = Sha1::digest(password);
    let stage_two = Sha1::digest(stage_one);
    let mut challenge = Sha1::new();
    challenge.update(salt);
    challenge.update(stage_two);
    let challenge = challenge.finalize();
    let mut response = [0; 20];
    for index in 0..response.len() {
        response[index] = stage_one[index] ^ challenge[index];
    }
    response
}

fn authenticate_ping_quit(address: std::net::SocketAddr) -> u32 {
    let mut client = TcpStream::connect(address).unwrap();
    let mut reader = PacketReader::new(client.try_clone().unwrap());
    reader.set_sequence(0);
    let (connection_id, salt) = handshake_fields(&reader.read_packet().unwrap());
    let capabilities = ClientProtocol41
        | ClientSecureConnection
        | ClientPluginAuth
        | ClientConnectAtts
        | ClientDeprecateEOF;
    let auth = native_response(b"secret", &salt);
    let mut response = Vec::new();
    response.extend_from_slice(&capabilities.to_le_bytes());
    response.extend_from_slice(&(DEFAULT_MAX_ALLOWED_PACKET as u32).to_le_bytes());
    response.push(46);
    response.extend_from_slice(&[0; 23]);
    response.extend_from_slice(b"alice\0");
    response.push(20);
    response.extend_from_slice(&auth);
    response.extend_from_slice(b"mysql_native_password\0");
    response.push(0);
    write_packet(&mut client, 1, &response);
    reader.set_sequence(2);
    assert_eq!(reader.read_packet().unwrap()[0], 0);
    write_packet(&mut client, 0, &[ComPing]);
    reader.set_sequence(1);
    assert_eq!(reader.read_packet().unwrap()[0], 0);
    write_packet(&mut client, 0, &[ComQuit]);
    connection_id
}

fn authenticate(address: std::net::SocketAddr) -> (TcpStream, PacketReader<TcpStream>) {
    let mut client = TcpStream::connect(address).unwrap();
    client
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    let mut reader = PacketReader::new(client.try_clone().unwrap());
    reader.set_sequence(0);
    let (_, salt) = handshake_fields(&reader.read_packet().unwrap());
    let capabilities = ClientProtocol41
        | ClientSecureConnection
        | ClientPluginAuth
        | ClientConnectAtts
        | ClientLocalFiles
        | ClientDeprecateEOF;
    let auth = native_response(b"secret", &salt);
    let mut response = Vec::new();
    response.extend_from_slice(&capabilities.to_le_bytes());
    response.extend_from_slice(&(DEFAULT_MAX_ALLOWED_PACKET as u32).to_le_bytes());
    response.push(46);
    response.extend_from_slice(&[0; 23]);
    response.extend_from_slice(b"alice\0");
    response.push(20);
    response.extend_from_slice(&auth);
    response.extend_from_slice(b"mysql_native_password\0");
    response.push(0);
    write_packet(&mut client, 1, &response);
    reader.set_sequence(2);
    assert_eq!(reader.read_packet().unwrap()[0], 0);
    (client, reader)
}

struct BlockingQueryState {
    entered: AtomicBool,
    cancelled: Mutex<bool>,
    wake: Condvar,
}

struct BlockingCancellation {
    state: Arc<BlockingQueryState>,
}

impl ActiveQueryCancellation for BlockingCancellation {
    fn cancel(&self) {
        *self.state.cancelled.lock().unwrap() = true;
        self.state.wake.notify_all();
    }
}

struct BlockingResultSet {
    state: Arc<BlockingQueryState>,
    _cancellation_lease: QueryCancellationLease,
}

impl ResultSetSource for BlockingResultSet {
    fn new_chunk(&self) -> Chunk {
        Chunk::new(self.field_types(), 8, 8)
    }

    fn field_types(&self) -> &[tidb_datatype::FieldType] {
        bigint()
    }

    fn next_chunk(&mut self, chunk: &mut Chunk) -> Result<(), tidb_terror::MysqlError> {
        let _ = chunk;
        self.state.entered.store(true, Ordering::Release);
        let mut cancelled = self.state.cancelled.lock().unwrap();
        while !*cancelled {
            cancelled = self.state.wake.wait(cancelled).unwrap();
        }
        Err("query cancelled by connection shutdown".into())
    }

    fn fields(&mut self) -> Result<Vec<ResultFieldMetadata>, tidb_terror::MysqlError> {
        Ok(vec![ResultFieldMetadata {
            schema: "campaign21".into(),
            table: "rows".into(),
            org_table: "rows".into(),
            name: "id".into(),
            org_name: "id".into(),
            empty_org_name: false,
            field_type: ResultFieldTypeMetadata {
                code: FieldTypeCode::LongLong,
                flags: 0x0003,
                flen: Some(20),
                decimal: Some(0),
                collation: tidb_charset::Collation::Binary,
            },
        }])
    }

    fn finish(&mut self) -> Result<(), tidb_terror::MysqlError> {
        Ok(())
    }

    fn close(&mut self) -> Result<(), tidb_terror::MysqlError> {
        Ok(())
    }
}

struct BlockingQuerySession {
    cancellation: ConnectionCancellation,
    state: Arc<BlockingQueryState>,
}

impl QuerySession for BlockingQuerySession {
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
        let cancellation = Arc::new(BlockingCancellation {
            state: Arc::clone(&self.state),
        });
        let lease = self.cancellation.install(cancellation);
        Ok(Some(QueryResult::new(Box::new(BlockingResultSet {
            state: Arc::clone(&self.state),
            _cancellation_lease: lease,
        }))))
    }
}

struct BlockingQueryFactory {
    state: Arc<BlockingQueryState>,
}

#[test]
fn command_token_is_shared_across_sockets_and_held_through_result_streaming() {
    for max_connections in [0, 3] {
        command_token_streaming_case(max_connections);
    }
}

fn command_token_streaming_case(max_connections: usize) {
    let state = Arc::new(BlockingQueryState {
        entered: AtomicBool::new(false),
        cancelled: Mutex::new(false),
        wake: Condvar::new(),
    });
    let factory = Arc::new(BlockingQueryFactory {
        state: Arc::clone(&state),
    });
    let mut config = config_with_token_limit("1");
    config.max_connections = max_connections;
    let node = ConcurrentSqlNode::bind(&config, factory, users().into()).unwrap();
    let address = node.local_addr().unwrap();
    let shutdown = node.shutdown_handle();
    let server = std::thread::spawn(move || node.run());
    let (mut first, first_reader) = authenticate(address);
    write_packet(
        &mut first,
        0,
        &[&[ComQuery][..], b"select blocked"].concat(),
    );
    let deadline = Instant::now() + Duration::from_secs(5);
    while !state.entered.load(Ordering::Acquire) {
        assert!(
            Instant::now() < deadline,
            "first result stream did not start"
        );
        std::thread::yield_now();
    }

    // An independent server gets its own permit even while this one is busy.
    let other =
        ConcurrentSqlNode::bind(&config, Arc::new(CommandFailureFactory), users().into()).unwrap();
    let other_address = other.local_addr().unwrap();
    let other_shutdown = other.shutdown_handle();
    let other_server = std::thread::spawn(move || other.run());
    let (mut other_client, mut other_reader) = authenticate(other_address);
    other_client
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    write_packet(&mut other_client, 0, &[ComPing]);
    other_reader.set_sequence(1);
    let independent_response = other_reader.read_packet();

    // Handshake is outside command admission even while the only token is held.
    let (mut second, mut reader) = authenticate(address);
    second
        .set_read_timeout(Some(Duration::from_millis(200)))
        .unwrap();
    write_packet(&mut second, 0, &[ComPing]);
    reader.set_sequence(1);
    let early = reader.read_packet();

    // Release before any assertions so the unchanged implementation also drains.
    *state.cancelled.lock().unwrap() = true;
    state.wake.notify_all();
    drop(first_reader);
    drop(first);
    write_packet(&mut other_client, 0, &[ComQuit]);
    drop(other_reader);
    drop(other_client);
    other_shutdown.shutdown();
    other_server.join().unwrap().unwrap();
    second
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    let response = match early.as_ref() {
        Ok(packet) => packet.clone(),
        Err(_) => reader.read_packet().unwrap(),
    };
    write_packet(&mut second, 0, &[ComQuit]);
    drop(reader);
    drop(second);
    shutdown.shutdown();
    server.join().unwrap().unwrap();
    assert_eq!(
        response[0], 0,
        "PING succeeds after the query releases its token"
    );
    assert!(early.is_err(), "PING bypassed the server's token limit");
    assert_eq!(
        independent_response.unwrap()[0],
        0,
        "independent server shared the busy server's permits"
    );
}

struct CommandFailureFactory;

struct CommandFailureSession;

impl QuerySessionFactory for CommandFailureFactory {
    type Session = CommandFailureSession;

    fn open_session(&self, _context: SessionContext) -> Result<Self::Session, MysqlError> {
        Ok(CommandFailureSession)
    }
}

impl QuerySession for CommandFailureSession {
    /// The injected commands are not SQL; any statement stands for them.
    fn parse_statement(&mut self, _sql: &str) -> Result<tidb_ast::Stmt, MysqlError> {
        Ok(tidb_parser::parse("SELECT 1").expect("a statement"))
    }

    fn execute_stmt<'a>(
        &'a mut self,
        sql: &str,
        _stmt: &tidb_ast::Stmt,
    ) -> Result<Option<QueryResult<'a>>, MysqlError> {
        assert_ne!(sql, "panic", "injected command panic");
        Err(MysqlError::unknown("injected command error"))
    }
}

#[test]
fn command_token_releases_on_error_no_response_quit_protocol_failure_and_panic() {
    let node = ConcurrentSqlNode::bind(
        &config_with_token_limit("1"),
        Arc::new(CommandFailureFactory),
        users().into(),
    )
    .unwrap();
    let address = node.local_addr().unwrap();
    let tracker = node.tracker();
    let server = std::thread::spawn(move || node.serve_connections(4));
    let (mut first, mut reader) = authenticate(address);
    first
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    for command in [
        [&[ComQuery][..], b"error"].concat(),
        [&[tidb_mysql::consts::ComStmtPrepare][..], b"select ?"].concat(),
        // Unknown prepared handle: dispatch returns a protocol ERR.
        vec![tidb_mysql::consts::ComStmtExecute, 123, 0, 0, 0, 0, 1, 0, 0, 0],
        vec![0xfe],
    ] {
        write_packet(&mut first, 0, &command);
        reader.set_sequence(1);
        assert_eq!(reader.read_packet().unwrap()[0], 0xff);
    }
    // COM_STMT_CLOSE has no response, but still must return its command token.
    write_packet(
        &mut first,
        0,
        &[tidb_mysql::consts::ComStmtClose, 123, 0, 0, 0],
    );
    write_packet(&mut first, 0, &[ComPing]);
    reader.set_sequence(1);
    assert_eq!(reader.read_packet().unwrap()[0], 0);
    write_packet(&mut first, 0, &[ComQuit]);
    drop(reader);
    drop(first);

    // Go answers a malformed COM_SET_OPTION with an ERR and keeps the
    // connection (`dispatch` returns `ErrMalformPacket`, `Run` writes it).
    {
        let (mut client, mut reader) = authenticate(address);
        client.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        write_packet(&mut client, 0, &[tidb_mysql::consts::ComSetOption]);
        reader.set_sequence(1);
        assert_eq!(reader.read_packet().unwrap()[0], 0xff);
        write_packet(&mut client, 0, &[ComPing]);
        reader.set_sequence(1);
        assert_eq!(reader.read_packet().unwrap()[0], 0);
        write_packet(&mut client, 0, &[ComQuit]);
    }
    for command in [[&[ComQuery][..], b"panic"].concat()] {
        let (mut client, mut reader) = authenticate(address);
        client
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        write_packet(&mut client, 0, &command);
        reader.set_sequence(1);
        // Go attempts an ERR before closing a panicked connection. This test
        // checks retirement and permit release; panic_recovery_source checks
        // the error response across commands and negotiated transports.
        match reader.read_packet() {
            Ok(packet) => {
                assert_eq!(packet[0], 0xff);
                assert!(matches!(
                    reader.read_packet(),
                    Err(tidb_protocol::PacketError::EndOfStream)
                ));
            }
            Err(error) => assert!(matches!(error, tidb_protocol::PacketError::EndOfStream)),
        }
    }
    let (mut last, mut reader) = authenticate(address);
    last.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    write_packet(&mut last, 0, &[ComPing]);
    reader.set_sequence(1);
    assert_eq!(reader.read_packet().unwrap()[0], 0);
    write_packet(&mut last, 0, &[ComQuit]);
    server.join().unwrap().unwrap();
    assert_eq!(tracker.active(), 0);
    assert_eq!(tracker.completed(), 4);
}

impl QuerySessionFactory for BlockingQueryFactory {
    type Session = BlockingQuerySession;

    fn open_session(&self, context: SessionContext) -> Result<Self::Session, MysqlError> {
        Ok(BlockingQuerySession {
            cancellation: context.cancellation,
            state: Arc::clone(&self.state),
        })
    }
}

#[test]
fn fixed_workers_hold_three_authenticated_sessions_concurrently_and_drain_all() {
    // pkg/server/server.go:549-625 startNetworkListener
    // pkg/server/server.go:753-855 onConn
    // pkg/server/tests/commontest/tidb_test.go:3206 TestConnectionWillNotLeak
    // pkg/server/tests/commontest/tidb_test.go:3295 TestConnectionCount
    let config = config();
    let barrier = Arc::new(Barrier::new(4));
    let factory = Arc::new(BarrierFactory {
        barrier: Arc::clone(&barrier),
        contexts: Mutex::new(Vec::new()),
        opening: AtomicUsize::new(0),
        max_opening: AtomicUsize::new(0),
    });
    let node = ConcurrentSqlNode::bind(&config, Arc::clone(&factory), Arc::new(users())).unwrap();
    let address = node.local_addr().unwrap();
    let tracker = node.tracker();
    let server = std::thread::spawn(move || node.serve_connections(3).unwrap());

    let clients = (0..3)
        .map(|_| std::thread::spawn(move || authenticate_ping_quit(address)))
        .collect::<Vec<_>>();
    barrier.wait();
    let mut client_ids = clients
        .into_iter()
        .map(|client| client.join().unwrap())
        .collect::<Vec<_>>();
    server.join().unwrap();

    client_ids.sort_unstable();
    let expected_ids = [1, 2, 3].map(|local_conn_id| {
        Gcid {
            server_id: 1,
            local_conn_id,
            is_64bits: false,
        }
        .to_conn_id()
    });
    assert_eq!(
        client_ids,
        expected_ids.map(|id| u32::try_from(id).unwrap())
    );
    for id in &client_ids {
        let (gcid, truncated) = parse_conn_id(u64::from(*id)).unwrap();
        assert!(!truncated);
        assert_eq!(gcid.server_id, 1);
        assert!(!gcid.is_64bits);
    }
    let mut session_ids = factory
        .contexts
        .lock()
        .unwrap()
        .iter()
        .map(|context| context.connection_id)
        .collect::<Vec<_>>();
    session_ids.sort_unstable();
    assert_eq!(session_ids, expected_ids);
    assert_eq!(factory.max_opening.load(Ordering::Acquire), 3);
    assert_eq!(tracker.max_active(), 3);
    assert!(tracker.max_active() <= config.max_connections);
    assert_eq!(tracker.accepted(), 3);
    assert_eq!(tracker.completed(), 3);
    assert_eq!(tracker.active(), 0);
    assert_eq!(tracker.failed(), 0);
}

#[test]
fn shutdown_stops_acceptance_and_forces_a_stalled_connection_after_grace() {
    // pkg/server/server_test.go:238 TestServerShutdownFlags
    // pkg/server/tests/commontest/tidb_test.go:1098 TestGracefulShutdown
    let mut config = config();
    config.max_connections = 1;
    let factory = Arc::new(BarrierFactory {
        barrier: Arc::new(Barrier::new(1)),
        contexts: Mutex::new(Vec::new()),
        opening: AtomicUsize::new(0),
        max_opening: AtomicUsize::new(0),
    });
    let node = ConcurrentSqlNode::bind(&config, factory, Arc::new(users()))
        .unwrap()
        .with_shutdown_grace(Duration::from_millis(20));
    let address = node.local_addr().unwrap();
    let tracker = node.tracker();
    let shutdown = node.shutdown_handle();
    let server = std::thread::spawn(move || node.run().unwrap());

    let client = TcpStream::connect(address).unwrap();
    let deadline = Instant::now() + Duration::from_secs(2);
    while tracker.active() != 1 {
        assert!(Instant::now() < deadline, "connection was not admitted");
        tidb_goruntime::proc::sleep(Duration::from_millis(1));
    }
    shutdown.shutdown();
    server.join().unwrap();
    drop(client);

    assert_eq!(tracker.accepted(), 1);
    assert_eq!(tracker.completed(), 1);
    assert_eq!(tracker.active(), 0);
    assert_eq!(tracker.failed(), 0);
}

#[test]
fn forced_shutdown_cancels_an_inflight_com_query_before_joining_worker() {
    // pkg/server/server_test.go:238 TestServerShutdownFlags
    // pkg/server/tests/commontest/tidb_test.go:1098 TestGracefulShutdown
    let mut config = config_with_token_limit("1");
    config.max_connections = 2;
    let state = Arc::new(BlockingQueryState {
        entered: AtomicBool::new(false),
        cancelled: Mutex::new(false),
        wake: Condvar::new(),
    });
    let factory = Arc::new(BlockingQueryFactory {
        state: Arc::clone(&state),
    });
    let node = ConcurrentSqlNode::bind(&config, factory, Arc::new(users()))
        .unwrap()
        .with_shutdown_grace(Duration::from_millis(20));
    let address = node.local_addr().unwrap();
    let tracker = node.tracker();
    let shutdown = node.shutdown_handle();
    let server = std::thread::spawn(move || node.run().unwrap());

    let (mut client, _reader) = authenticate(address);
    let mut query = vec![ComQuery];
    query.extend_from_slice(b"SELECT id FROM campaign21.rows");
    write_packet(&mut client, 0, &query);
    let deadline = Instant::now() + Duration::from_secs(2);
    while !state.entered.load(Ordering::Acquire) {
        assert!(
            Instant::now() < deadline,
            "ComQuery did not enter result pulling"
        );
        tidb_goruntime::proc::sleep(Duration::from_millis(1));
    }

    // A second connection waits on the same command owner. Cancelling its
    // running peer must release admission so the shutdown barrier can retire
    // both connections.
    let (mut waiting, mut waiting_reader) = authenticate(address);
    waiting
        .set_read_timeout(Some(Duration::from_millis(200)))
        .unwrap();
    write_packet(&mut waiting, 0, &[ComPing]);
    waiting_reader.set_sequence(1);
    let early = waiting_reader.read_packet();
    shutdown.shutdown();
    server.join().unwrap();
    assert!(early.is_err(), "waiting command bypassed admission");
    assert!(*state.cancelled.lock().unwrap());
    assert_eq!(tracker.active(), 0);
    assert_eq!(tracker.accepted(), 2);
    assert_eq!(tracker.completed(), 2);
    assert_eq!(tracker.failed(), 0);
}

#[test]
fn command_dispatch_exports_success_and_error_counters() {
    let factory = Arc::new(BarrierFactory {
        barrier: Arc::new(Barrier::new(1)),
        contexts: Mutex::new(Vec::new()),
        opening: AtomicUsize::new(0),
        max_opening: AtomicUsize::new(0),
    });
    let node = ConcurrentSqlNode::bind(&config(), factory, Arc::new(users())).unwrap();
    let address = node.local_addr().unwrap();
    let tracker = node.tracker();
    let shutdown = node.shutdown_handle();
    let server = std::thread::spawn(move || node.run().unwrap());
    let (mut client, mut reader) = authenticate(address);
    write_packet(&mut client, 0, &[ComPing]);
    reader.set_sequence(1);
    assert_eq!(reader.read_packet().unwrap()[0], 0);
    write_packet(&mut client, 0, &[127]);
    reader.set_sequence(1);
    assert_eq!(reader.read_packet().unwrap()[0], 0xff);
    write_packet(&mut client, 0, &[ComQuit]);
    let deadline = Instant::now() + Duration::from_secs(3);
    while tracker.completed() == 0 {
        assert!(Instant::now() < deadline);
        tidb_goruntime::proc::sleep(Duration::from_millis(1));
    }
    shutdown.shutdown();
    server.join().unwrap();
    let text = prometheus::TextEncoder::new()
        .encode_to_string(&prometheus::gather())
        .unwrap();
    assert!(
        text.contains("tidb_server_handle_command_duration_seconds_count{"),
        "completed commands must observe duration: {text}"
    );
    for (command, result) in [("Ping", "OK"), ("127", "Error")] {
        assert!(
            text.lines()
                .any(|line| line.starts_with("tidb_server_query_total{")
                    && line.contains(&format!("type=\"{command}\""))
                    && line.contains(&format!("result=\"{result}\""))
                    && line.contains("resource_group=\"default\"")
                    && line.rsplit_once(' ').unwrap().1.parse::<f64>().unwrap() >= 1.0),
            "missing completed {command}/{result} command metric: {text}"
        );
    }
}

struct MetricsSession {
    group: &'static str,
}
struct MetricsFactory;
impl QuerySessionFactory for MetricsFactory {
    type Session = MetricsSession;
    fn open_session(&self, _: SessionContext) -> Result<MetricsSession, MysqlError> {
        Ok(MetricsSession {
            group: "metrics-before",
        })
    }
}
impl QuerySession for MetricsSession {
    fn metrics_resource_group(&self) -> &str {
        self.group
    }
    fn metrics_statement_resource_group(&self) -> &str {
        "metrics-statement-hint"
    }
    fn parse_statement(&mut self, sql: &str) -> Result<tidb_ast::Stmt, MysqlError> {
        // A fixture session takes any command text; one that is not SQL
        // stands as a plain statement.
        Ok(tidb_parser::parse(sql)
            .unwrap_or_else(|_| tidb_parser::parse("SELECT 1").expect("a statement")))
    }
    fn execute_stmt<'a>(
        &'a mut self,
        sql: &str,
        _stmt: &tidb_ast::Stmt,
    ) -> Result<Option<QueryResult<'a>>, MysqlError> {
        if sql == "BEGIN" || sql.starts_with("CREATE") {
            return Ok(None);
        }
        if sql.starts_with("SET") {
            self.group = "metrics-after";
            return Ok(None);
        }
        Err(MysqlError::unknown("metrics fixture execution error"))
    }
    fn prepare_general(
        &mut self,
        sql: &str,
    ) -> Result<tidb_server::PreparedGeneral, MysqlError> {
        Ok(tidb_server::PreparedGeneral::new(sql.to_owned(), 0, Vec::new()))
    }
    fn execute_general<'a>(
        &'a mut self,
        statement: &tidb_server::PreparedGeneral,
        _values: &[tidb_param::PreparedValue],
    ) -> Result<tidb_server::GeneralExecuteOutcome<'a>, MysqlError> {
        if &**statement.sql() != "BEGIN" {
            return Err(MysqlError::unknown("only a prepared BEGIN is part of this fixture"));
        }
        Ok(tidb_server::GeneralExecuteOutcome::Write(tidb_executor::ddl_exec::WriteOutcome::default()))
    }
}

#[test]
fn query_metrics_use_post_dispatch_group_and_exclude_text_ddl() {
    let node =
        ConcurrentSqlNode::bind(&config(), Arc::new(MetricsFactory), Arc::new(users())).unwrap();
    let address = node.local_addr().unwrap();
    let tracker = node.tracker();
    let shutdown = node.shutdown_handle();
    let server = std::thread::spawn(move || node.run().unwrap());
    let (mut client, mut reader) = authenticate(address);
    for (sql, expected) in [
        ("SET @x=1", 0),
        ("CREATE TABLE t(id INT)", 0),
        ("SELECT 1", 0xff),
    ] {
        let mut payload = vec![ComQuery];
        payload.extend_from_slice(sql.as_bytes());
        write_packet(&mut client, 0, &payload);
        reader.set_sequence(1);
        assert_eq!(reader.read_packet().unwrap()[0], expected);
    }
    write_packet(&mut client, 0, &[ComPing]);
    reader.set_sequence(1);
    assert_eq!(reader.read_packet().unwrap()[0], 0);
    write_packet(&mut client, 0, &[ComQuit]);
    let deadline = Instant::now() + Duration::from_secs(3);
    while tracker.completed() == 0 {
        assert!(Instant::now() < deadline);
        tidb_goruntime::proc::sleep(Duration::from_millis(1));
    }
    shutdown.shutdown();
    server.join().unwrap();
    let text = prometheus::TextEncoder::new()
        .encode_to_string(&prometheus::gather())
        .unwrap();
    for result in ["OK", "Error"] {
        let line = text
            .lines()
            .find(|line| {
                line.starts_with("tidb_server_query_total{")
                    && line.contains("type=\"Query\"")
                    && line.contains("resource_group=\"metrics-after\"")
                    && line.contains(&format!("result=\"{result}\""))
            })
            .expect("post-dispatch group counter");
        assert!(line.ends_with(" 1"), "DDL must not contribute: {line}");
    }
    assert!(
        text.lines().any(|line| line
            .starts_with("tidb_server_handle_command_duration_seconds_count{")
            && line.contains("sql_type=\"Select\"")
            && line.contains("resource_group=\"metrics-statement-hint\"")
            && line.ends_with(" 3")),
        "{text}"
    );
}

#[test]
fn prepared_execute_exports_cached_statement_label() {
    let node =
        ConcurrentSqlNode::bind(&config(), Arc::new(MetricsFactory), Arc::new(users())).unwrap();
    let address = node.local_addr().unwrap();
    let tracker = node.tracker();
    let shutdown = node.shutdown_handle();
    let server = std::thread::spawn(move || node.run().unwrap());
    let (mut client, mut reader) = authenticate(address);
    let mut prepare = vec![22];
    prepare.extend_from_slice(b"BEGIN");
    write_packet(&mut client, 0, &prepare);
    reader.set_sequence(1);
    let response = reader.read_packet().unwrap();
    assert_eq!(response[0], 0);
    let statement_id = &response[1..5];
    let mut execute = vec![23];
    execute.extend_from_slice(statement_id);
    execute.push(0);
    execute.extend_from_slice(&1_u32.to_le_bytes());
    write_packet(&mut client, 0, &execute);
    reader.set_sequence(1);
    assert_eq!(reader.read_packet().unwrap()[0], 0);
    write_packet(&mut client, 0, &[ComQuit]);
    let deadline = Instant::now() + Duration::from_secs(3);
    while tracker.completed() == 0 {
        assert!(Instant::now() < deadline);
        tidb_goruntime::proc::sleep(Duration::from_millis(1));
    }
    shutdown.shutdown();
    server.join().unwrap();
    let text = prometheus::TextEncoder::new()
        .encode_to_string(&prometheus::gather())
        .unwrap();
    assert!(
        text.lines()
            .any(|line| line.starts_with("tidb_server_query_total{")
                && line.contains("type=\"StmtExecute\"")
                && line.contains("result=\"OK\"")
                && line.ends_with(" 1")),
        "{text}"
    );
    assert!(
        text.lines().any(|line| line
            .starts_with("tidb_server_handle_command_duration_seconds_count{")
            && line.contains("sql_type=\"Begin\"")
            && line.ends_with(" 2")),
        "{text}"
    );
}

/// Go's `socket` listener (`server.go`'s `net.Listen("unix", cfg.Socket)`):
/// a stale socket file is cleaned up first (`cleanupStaleSocket`), a client
/// logs in over the Unix-domain socket as `localhost` (`PeerHost`), and the
/// socket file goes with the listener.
#[cfg(unix)]
#[test]
fn a_client_logs_in_over_the_unix_socket_like_go() {
    use std::os::unix::net::{UnixListener, UnixStream};
    let path = std::env::temp_dir().join(format!("tidb-socket-{}.sock", std::process::id()));
    let _ = std::fs::remove_file(&path);
    // A socket file nothing listens on any more.
    drop(UnixListener::bind(&path).unwrap());
    assert!(path.exists());

    let mut config = config();
    config.socket = path.to_str().unwrap().to_owned();
    let factory = Arc::new(BarrierFactory {
        barrier: Arc::new(Barrier::new(1)),
        contexts: Mutex::new(Vec::new()),
        opening: AtomicUsize::new(0),
        max_opening: AtomicUsize::new(0),
    });
    let node = ConcurrentSqlNode::bind(&config, Arc::clone(&factory), Arc::new(users())).unwrap();
    // A live socket is never taken over.
    let error = ConcurrentSqlNode::bind(&config, Arc::clone(&factory), Arc::new(users()))
        .err()
        .expect("the second node refuses the live socket");
    assert!(format!("{error:?}").contains("exists and is functional"), "{error:?}");
    let shutdown = node.shutdown_handle();
    let tracker = node.tracker();
    let server = std::thread::spawn(move || node.run());

    let mut client = UnixStream::connect(&path).unwrap();
    let mut reader = PacketReader::new(client.try_clone().unwrap());
    reader.set_sequence(0);
    let (_, salt) = handshake_fields(&reader.read_packet().unwrap());
    let capabilities = ClientProtocol41
        | ClientSecureConnection
        | ClientPluginAuth
        | ClientConnectAtts
        | ClientDeprecateEOF;
    let mut response = Vec::new();
    response.extend_from_slice(&capabilities.to_le_bytes());
    response.extend_from_slice(&(DEFAULT_MAX_ALLOWED_PACKET as u32).to_le_bytes());
    response.push(46);
    response.extend_from_slice(&[0; 23]);
    response.extend_from_slice(b"alice\0");
    response.push(20);
    response.extend_from_slice(&native_response(b"secret", &salt));
    response.extend_from_slice(b"mysql_native_password\0");
    response.push(0);
    let send = |client: &mut UnixStream, sequence: u8, payload: &[u8]| {
        let mut writer = PacketWriter::with_sequence(client, sequence);
        writer.write_packet(payload).unwrap();
        writer.flush().unwrap();
    };
    send(&mut client, 1, &response);
    reader.set_sequence(2);
    assert_eq!(reader.read_packet().unwrap()[0], 0, "auth OK over the socket");
    send(&mut client, 0, &[ComPing]);
    reader.set_sequence(1);
    assert_eq!(reader.read_packet().unwrap()[0], 0);
    send(&mut client, 0, &[ComQuit]);
    // The live-socket check dialed the socket too (Go's `net.Dial`), so the
    // client is the second connection served.
    let deadline = Instant::now() + Duration::from_secs(5);
    while tracker.completed() < 2 {
        assert!(Instant::now() < deadline, "the client was never served");
        tidb_goruntime::proc::sleep(Duration::from_millis(5));
    }
    shutdown.shutdown();
    server.join().unwrap().unwrap();

    let contexts = factory.contexts.lock().unwrap();
    assert_eq!(contexts.len(), 1);
    assert_eq!(contexts[0].peer_addr, tidb_session::domain::peer_address::PeerAddress::Unix);
    assert_eq!(contexts[0].peer_addr.peer_host(), "localhost");
    // A Unix socket negotiates no TLS: Go's `TLSConnectionState` stays nil.
    assert_eq!(contexts[0].tls_state, None);
    assert!(!path.exists(), "the socket file goes with the listener");
}

/// Go `cleanupStaleSocket` refuses a path that is not a socket file.
#[cfg(unix)]
#[test]
fn a_regular_file_at_the_socket_path_is_refused_like_go() {
    let path = std::env::temp_dir().join(format!("tidb-socket-file-{}.sock", std::process::id()));
    std::fs::write(&path, b"not a socket").unwrap();
    let mut config = config();
    config.socket = path.to_str().unwrap().to_owned();
    let factory = Arc::new(BarrierFactory {
        barrier: Arc::new(Barrier::new(1)),
        contexts: Mutex::new(Vec::new()),
        opening: AtomicUsize::new(0),
        max_opening: AtomicUsize::new(0),
    });
    let error = ConcurrentSqlNode::bind(&config, factory, Arc::new(users()))
        .err()
        .expect("a regular file is not taken over");
    assert!(format!("{error:?}").contains("instead of a socket file"), "{error:?}");
    assert!(path.exists(), "the file is left alone");
    std::fs::remove_file(&path).unwrap();
}

/// Records what the connection asked of [`RetrySession`].
#[derive(Default)]
struct RetryLog(Mutex<Vec<String>>);

struct RetryFactory(Arc<RetryLog>);

struct RetrySession {
    log: Arc<RetryLog>,
    retrying: bool,
}

impl QuerySessionFactory for RetryFactory {
    type Session = RetrySession;

    fn open_session(&self, _context: SessionContext) -> Result<Self::Session, MysqlError> {
        Ok(RetrySession {
            log: Arc::clone(&self.0),
            retrying: false,
        })
    }
}

impl QuerySession for RetrySession {
    fn parse_statement(&mut self, sql: &str) -> Result<tidb_ast::Stmt, MysqlError> {
        Ok(tidb_parser::parse(sql).expect("a statement"))
    }

    /// The first run meets a write conflict its transaction can retry (an
    /// `RCCheckTS` read); the re-run, under `RetryInfo.Retrying`, succeeds.
    fn execute_stmt<'a>(
        &'a mut self,
        _sql: &str,
        _stmt: &tidb_ast::Stmt,
    ) -> Result<Option<QueryResult<'a>>, MysqlError> {
        self.log
            .0
            .lock()
            .unwrap()
            .push(format!("execute retrying={}", self.retrying));
        if self.retrying {
            Ok(None)
        } else {
            Err(MysqlError::new(9007, *b"HY000", "write conflict"))
        }
    }

    fn prepare_general(
        &mut self,
        sql: &str,
    ) -> Result<tidb_server::PreparedGeneral, MysqlError> {
        Ok(tidb_server::PreparedGeneral::new(sql.to_owned(), 0, Vec::new()))
    }

    /// The binary execute meets the same retryable conflict.
    fn execute_general<'a>(
        &'a mut self,
        _statement: &tidb_server::PreparedGeneral,
        _values: &[tidb_param::PreparedValue],
    ) -> Result<tidb_server::GeneralExecuteOutcome<'a>, MysqlError> {
        self.log
            .0
            .lock()
            .unwrap()
            .push(format!("execute retrying={}", self.retrying));
        if self.retrying {
            Ok(tidb_server::GeneralExecuteOutcome::Write(
                tidb_executor::ddl_exec::WriteOutcome::default(),
            ))
        } else {
            Err(MysqlError::new(9007, *b"HY000", "write conflict"))
        }
    }

    fn retry_after_query_error(&mut self, error: &MysqlError) -> Result<bool, MysqlError> {
        Ok(error.code == 9007)
    }

    fn retrying(&self) -> bool {
        self.retrying
    }

    fn set_retrying(&mut self, retrying: bool) {
        self.retrying = retrying;
    }

    fn reopen_statement_boundary(&mut self, fallback_error: Option<&MysqlError>) {
        self.log
            .0
            .lock()
            .unwrap()
            .push(format!("reopen {:?}", fallback_error.map(|error| error.code)));
    }
}

/// Go `clientConn.handleQuery`: a statement that failed before any row
/// reached the client is re-run once, with `RetryInfo.Retrying` set, when its
/// transaction answers `StmtActionRetryReady`; the client sees only the
/// re-run's answer.
#[test]
fn a_statement_its_transaction_retries_is_re_run_once_before_the_client_sees_it() {
    let log = Arc::new(RetryLog::default());
    let node = ConcurrentSqlNode::bind(
        &config(),
        Arc::new(RetryFactory(Arc::clone(&log))),
        users().into(),
    )
    .unwrap();
    let address = node.local_addr().unwrap();
    let shutdown = node.shutdown_handle();
    let server = std::thread::spawn(move || node.serve_connections(1));
    let (mut client, mut reader) = authenticate(address);
    client
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    write_packet(&mut client, 0, &[&[ComQuery][..], b"SELECT 1"].concat());
    reader.set_sequence(1);
    assert_eq!(reader.read_packet().unwrap()[0], 0, "the re-run's OK");
    write_packet(&mut client, 0, &[ComQuit]);
    drop(reader);
    drop(client);
    shutdown.shutdown();
    server.join().unwrap().unwrap();
    assert_eq!(
        *log.0.lock().unwrap(),
        ["execute retrying=false", "reopen None", "execute retrying=true"]
    );
}

/// Go `runStmtWithRetry` (23184f3f3f6): what the connection asks of a
/// session whose first execute fails with a retryable write conflict.
struct ClassifyFactory {
    log: Arc<RetryLog>,
    /// `RetryInfo.Retrying` when the statement starts.
    retrying: bool,
    /// `OnStmtErrorForNextAction` fails with its own error.
    classify_error: bool,
}

struct ClassifySession {
    log: Arc<RetryLog>,
    retrying: bool,
    classify_error: bool,
    executions: usize,
}

impl QuerySessionFactory for ClassifyFactory {
    type Session = ClassifySession;

    fn open_session(&self, _context: SessionContext) -> Result<Self::Session, MysqlError> {
        Ok(ClassifySession {
            log: Arc::clone(&self.log),
            retrying: self.retrying,
            classify_error: self.classify_error,
            executions: 0,
        })
    }
}

impl ClassifySession {
    fn push(&self, entry: String) {
        self.log.0.lock().unwrap().push(entry);
    }
}

impl QuerySession for ClassifySession {
    fn parse_statement(&mut self, sql: &str) -> Result<tidb_ast::Stmt, MysqlError> {
        Ok(tidb_parser::parse(sql).expect("a statement"))
    }

    fn execute_stmt<'a>(
        &'a mut self,
        _sql: &str,
        _stmt: &tidb_ast::Stmt,
    ) -> Result<Option<QueryResult<'a>>, MysqlError> {
        self.executions += 1;
        self.push(format!("execute {}", self.executions));
        if self.executions == 1 {
            Err(MysqlError::new(9007, *b"HY000", "write conflict"))
        } else {
            Ok(None)
        }
    }

    fn retry_after_query_error(&mut self, error: &MysqlError) -> Result<bool, MysqlError> {
        self.push(format!("classify {}", error.code));
        if self.classify_error {
            Err(MysqlError::new(1105, *b"HY000", "classification failed"))
        } else {
            Ok(error.code == 9007)
        }
    }

    fn retrying(&self) -> bool {
        self.retrying
    }

    fn set_retrying(&mut self, retrying: bool) {
        self.push(format!("retrying={retrying}"));
        self.retrying = retrying;
    }
}

/// Runs `sql` over ComQuery against a [`ClassifyFactory`] session; returns
/// the answer packet and the session's log.
fn run_classified(sql: &str, retrying: bool, classify_error: bool) -> (Vec<u8>, Vec<String>) {
    let log = Arc::new(RetryLog::default());
    let node = ConcurrentSqlNode::bind(
        &config(),
        Arc::new(ClassifyFactory { log: Arc::clone(&log), retrying, classify_error }),
        users().into(),
    )
    .unwrap();
    let address = node.local_addr().unwrap();
    let shutdown = node.shutdown_handle();
    let server = std::thread::spawn(move || node.serve_connections(1));
    let (mut client, mut reader) = authenticate(address);
    client.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    write_packet(&mut client, 0, &[&[ComQuery][..], sql.as_bytes()].concat());
    reader.set_sequence(1);
    let answer = reader.read_packet().unwrap();
    write_packet(&mut client, 0, &[ComQuit]);
    drop(reader);
    drop(client);
    shutdown.shutdown();
    server.join().unwrap().unwrap();
    let log = log.0.lock().unwrap().clone();
    (answer, log)
}

fn error_code(packet: &[u8]) -> u16 {
    assert_eq!(packet[0], 0xff, "an error packet: {packet:?}");
    u16::from_le_bytes([packet[1], packet[2]])
}

/// Go restores `RetryInfo.Retrying` to the value it had before the re-run.
#[test]
fn a_re_run_restores_the_prior_retrying_flag() {
    let (answer, log) = run_classified("SELECT 1", true, false);
    assert_eq!(answer[0], 0, "the re-run's OK");
    assert_eq!(log, ["execute 1", "classify 9007", "retrying=true", "execute 2", "retrying=true"]);
    let (answer, log) = run_classified("SELECT 1", false, false);
    assert_eq!(answer[0], 0, "the re-run's OK");
    assert_eq!(log, ["execute 1", "classify 9007", "retrying=true", "execute 2", "retrying=false"]);
}

/// Go returns `OnStmtErrorForNextAction`'s own error in place of the
/// statement's, and does not re-run.
#[test]
fn a_classification_error_replaces_the_statement_error() {
    let (answer, log) = run_classified("SELECT 1", false, true);
    assert_eq!(error_code(&answer), 1105);
    assert!(String::from_utf8_lossy(&answer).contains("classification failed"), "{answer:?}");
    assert_eq!(log, ["execute 1", "classify 9007"]);
}

/// Go classifies an attempt that may not be repeated (`LOAD DATA LOCAL` may
/// have streamed a client file) and answers its error without a re-run.
#[test]
fn an_unsafe_attempt_is_classified_but_not_re_run() {
    let (answer, log) = run_classified("LOAD DATA LOCAL INFILE '/tmp/f' INTO TABLE t", false, false);
    assert_eq!(error_code(&answer), 9007);
    assert_eq!(log, ["execute 1", "classify 9007"]);
}

struct FallbackFactory(Arc<RetryLog>);

struct FallbackSession {
    log: Arc<RetryLog>,
    fallback: bool,
}

impl QuerySessionFactory for FallbackFactory {
    type Session = FallbackSession;

    fn open_session(&self, _context: SessionContext) -> Result<Self::Session, MysqlError> {
        Ok(FallbackSession {
            log: Arc::clone(&self.0),
            fallback: false,
        })
    }
}

impl QuerySession for FallbackSession {
    fn parse_statement(&mut self, sql: &str) -> Result<tidb_ast::Stmt, MysqlError> {
        Ok(tidb_parser::parse(sql).expect("a statement"))
    }

    /// TiFlash times out while it is a read engine; the TiKV re-run succeeds.
    fn execute_stmt<'a>(
        &'a mut self,
        _sql: &str,
        _stmt: &tidb_ast::Stmt,
    ) -> Result<Option<QueryResult<'a>>, MysqlError> {
        self.log
            .0
            .lock()
            .unwrap()
            .push(format!("execute fallback={}", self.fallback));
        if self.fallback {
            Ok(None)
        } else {
            Err(MysqlError::new(9012, *b"HY000", "TiFlash server timeout"))
        }
    }

    fn prepare_general(
        &mut self,
        sql: &str,
    ) -> Result<tidb_server::PreparedGeneral, MysqlError> {
        Ok(tidb_server::PreparedGeneral::new(sql.to_owned(), 0, Vec::new()))
    }

    /// The binary execute times out on TiFlash the same way.
    fn execute_general<'a>(
        &'a mut self,
        _statement: &tidb_server::PreparedGeneral,
        _values: &[tidb_param::PreparedValue],
    ) -> Result<tidb_server::GeneralExecuteOutcome<'a>, MysqlError> {
        self.log
            .0
            .lock()
            .unwrap()
            .push(format!("execute fallback={}", self.fallback));
        if self.fallback {
            Ok(tidb_server::GeneralExecuteOutcome::Write(
                tidb_executor::ddl_exec::WriteOutcome::default(),
            ))
        } else {
            Err(MysqlError::new(9012, *b"HY000", "TiFlash server timeout"))
        }
    }

    fn append_statement_error(&mut self, error: &MysqlError) {
        self.log
            .0
            .lock()
            .unwrap()
            .push(format!("append {} fallback={}", error.code, self.fallback));
    }

    fn tiflash_fallback_allowed(&self, code: u16) -> bool {
        code == 9012
    }

    fn set_tiflash_fallback(&mut self, on: bool) {
        self.fallback = on;
    }

    fn with_write_retry_usage(&mut self, same_ctx: bool) {
        self.log.0.lock().unwrap().push(format!("usage same_ctx={same_ctx}"));
    }

    fn clear_write_retry_usage(&mut self) {
        self.log.0.lock().unwrap().push("usage cleared".to_owned());
    }

    fn reopen_statement_boundary(&mut self, fallback_error: Option<&MysqlError>) {
        self.log
            .0
            .lock()
            .unwrap()
            .push(format!("reopen {:?}", fallback_error.map(|error| error.code)));
    }
}

/// Go `clientConn.handleQuery`: a statement that met a TiFlash server
/// timeout before any row reached the client is re-run once with TiFlash
/// out of `IsolationReadEngines` -- the error carried into the re-run as a
/// warning -- and TiFlash is back for the next statement.
#[test]
fn a_tiflash_timeout_falls_back_to_tikv_once() {
    let log = Arc::new(RetryLog::default());
    let node = ConcurrentSqlNode::bind(
        &config(),
        Arc::new(FallbackFactory(Arc::clone(&log))),
        users().into(),
    )
    .unwrap();
    let address = node.local_addr().unwrap();
    let shutdown = node.shutdown_handle();
    let server = std::thread::spawn(move || node.serve_connections(1));
    let (mut client, mut reader) = authenticate(address);
    client
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    for _ in 0..2 {
        write_packet(&mut client, 0, &[&[ComQuery][..], b"SELECT 1"].concat());
        reader.set_sequence(1);
        assert_eq!(reader.read_packet().unwrap()[0], 0, "the TiKV re-run's OK");
    }
    write_packet(&mut client, 0, &[ComQuit]);
    drop(reader);
    drop(client);
    shutdown.shutdown();
    server.join().unwrap().unwrap();
    assert_eq!(
        *log.0.lock().unwrap(),
        [
            "execute fallback=false",
            "usage same_ctx=false",
            "reopen Some(9012)",
            "execute fallback=true",
            "usage cleared",
            // The second statement reads TiFlash again.
            "execute fallback=false",
            "usage same_ctx=false",
            "reopen Some(9012)",
            "execute fallback=true",
            "usage cleared",
        ]
    );
}

/// Go `executePlanCacheStmt`: a binary execute that failed before any row
/// reached the client is re-run once -- under `RetryInfo.Retrying` when its
/// transaction answers `StmtActionRetryReady`, or with TiFlash out of the read
/// engines after a TiFlash server timeout, whose error is appended after the
/// re-run (no parser warnings travel; the statement context resets itself).
/// Both switches are off again for the next execute.
#[test]
fn a_binary_execute_retries_and_falls_back_once_like_go() {
    fn run<F: QuerySessionFactory + 'static>(factory: F) {
        let node = ConcurrentSqlNode::bind(&config(), Arc::new(factory), users().into()).unwrap();
        let address = node.local_addr().unwrap();
        let shutdown = node.shutdown_handle();
        let server = std::thread::spawn(move || node.serve_connections(1));
        let (mut client, mut reader) = authenticate(address);
        client
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        write_packet(
            &mut client,
            0,
            &[&[tidb_mysql::consts::ComStmtPrepare][..], b"SELECT 1"].concat(),
        );
        reader.set_sequence(1);
        let prepared = reader.read_packet().unwrap();
        assert_eq!(prepared[0], 0, "the prepare OK");
        let statement_id = &prepared[1..5];
        for _ in 0..2 {
            let execute = [
                &[tidb_mysql::consts::ComStmtExecute][..],
                statement_id,
                &[0, 1, 0, 0, 0],
            ]
            .concat();
            write_packet(&mut client, 0, &execute);
            reader.set_sequence(1);
            assert_eq!(reader.read_packet().unwrap()[0], 0, "the re-run's OK");
        }
        write_packet(&mut client, 0, &[ComQuit]);
        drop(reader);
        drop(client);
        shutdown.shutdown();
        server.join().unwrap().unwrap();
    }
    let log = Arc::new(RetryLog::default());
    run(RetryFactory(Arc::clone(&log)));
    assert_eq!(
        *log.0.lock().unwrap(),
        [
            "execute retrying=false",
            "execute retrying=true",
            "execute retrying=false",
            "execute retrying=true",
        ]
    );
    let log = Arc::new(RetryLog::default());
    run(FallbackFactory(Arc::clone(&log)));
    assert_eq!(
        *log.0.lock().unwrap(),
        [
            "execute fallback=false",
            "usage same_ctx=true",
            "execute fallback=true",
            // Appended after the re-run, before TiFlash is restored.
            "append 9012 fallback=true",
            "usage cleared",
            "execute fallback=false",
            "usage same_ctx=true",
            "execute fallback=true",
            "append 9012 fallback=true",
            "usage cleared",
        ]
    );
}
