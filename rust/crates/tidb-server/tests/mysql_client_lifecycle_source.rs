// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.

#![allow(missing_docs)]

use crate::result_rows::{bigint, fill};
use tidb_chunk::chunk::Chunk;
use tidb_executor::adapter::{ResultFieldMetadata, ResultFieldTypeMetadata};
use std::borrow::Cow;
use std::collections::VecDeque;
use std::fs;
use std::net::{TcpListener, TcpStream};
use std::path::PathBuf;
use std::sync::{Arc, LazyLock};
use tidb_goruntime::sync::Mutex;

use sha1::{Digest, Sha1};
use tidb_datatype::{Datum, FieldType, FieldTypeCode};
use tidb_executor::StatementMemory;
use tidb_vardef::OomAction;
use tidb_planner::transaction_control::{classify_transaction_control, TransactionControl};
use tidb_protocol::PacketReader;
use tidb_protocol::PacketWriter;
use tidb_mysql::consts::ComInitDB;
use tidb_mysql::consts::ComPing;
use tidb_mysql::consts::ComQuery;
use tidb_mysql::consts::ComQuit;
use tidb_mysql::consts::ComStmtClose;
use tidb_mysql::consts::ComStmtExecute;
use tidb_mysql::consts::ComStmtFetch;
use tidb_mysql::consts::ComStmtPrepare;
use tidb_mysql::consts::ComStmtReset;
use tidb_mysql::consts::ComStmtSendLongData;
use tidb_protocol::DEFAULT_MAX_ALLOWED_PACKET;
use tidb_server_internal_column::TYPE_BLOB;
use tidb_format_textrow::TYPE_LONGLONG;
use tidb_server::{serve_mysql_connection, ConfiguredUserStore, ConnectionCancellation, ConnectionExit, ConnectionTracker, GeneralExecuteOutcome, PreparedGeneral, QueryResult, QuerySession, QuerySessionFactory, ResultSetSource, SessionContext};
use tidb_variable::wire_status::WireStatus;
use tidb_variable::wire_status::SERVER_STATUS_IN_TRANS;
use tidb_terror::MysqlError;
use tidb_executor::ddl_exec::WriteOutcome;
use tidb_executor::stmt_ctx_build::ResultMaterializationAuthority;
use tidb_spill_storage::{SpillEncryptionMethod, SpillStorage, SpillStorageSpec};

const CLIENT_PROTOCOL_41: u32 = 1 << 9;
const CLIENT_SECURE_CONNECTION: u32 = 1 << 15;
const CLIENT_PLUGIN_AUTH: u32 = 1 << 19;
const CLIENT_CONNECT_ATTRS: u32 = 1 << 20;
const CLIENT_DEPRECATE_EOF: u32 = 1 << 24;
const CLIENT_LOCAL_FILES: u32 = 1 << 7;

#[derive(Default)]
struct Lifecycle {
    next_batches: usize,
    finished: usize,
    closed: usize,
    source_dropped: usize,
    snapshot_released: usize,
}

fn two_bigints() -> &'static [FieldType] {
    static TYPES: LazyLock<[FieldType; 2]> =
        LazyLock::new(|| std::array::from_fn(|_| FieldType::new(FieldTypeCode::LongLong)));
    &*TYPES
}

fn varchar() -> &'static [FieldType] {
    static TYPES: LazyLock<[FieldType; 1]> =
        LazyLock::new(|| [FieldType::new(FieldTypeCode::Varchar)]);
    &*TYPES
}

struct Rows {
    rows: VecDeque<Vec<Datum>>,
    lifecycle: Arc<Mutex<Lifecycle>>,
}

impl ResultSetSource for Rows {
    fn new_chunk(&self) -> Chunk {
        Chunk::new(self.field_types(), 8, 8)
    }

    fn field_types(&self) -> &[tidb_datatype::FieldType] {
        two_bigints()
    }

    fn next_chunk(&mut self, chunk: &mut Chunk) -> Result<(), tidb_terror::MysqlError> {
        fill(chunk, self.rows.drain(..));
        Ok(())
    }

    fn fields(&mut self) -> Result<Vec<ResultFieldMetadata>, tidb_terror::MysqlError> {
        Ok(vec![
            ResultFieldMetadata {
                schema: "campaign20".into(),
                table: "rows".into(),
                org_table: "rows".into(),
                name: "amount".into(),
                org_name: "balance".into(),
                empty_org_name: false,
                field_type: ResultFieldTypeMetadata {
                    code: FieldTypeCode::LongLong,
                    flags: 0x0001,
                    flen: Some(20),
                    decimal: Some(0),
                    collation: tidb_charset::Collation::Binary,
                },
            },
            ResultFieldMetadata {
                schema: "campaign20".into(),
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
            },
        ])
    }

    fn finish(&mut self) -> Result<(), tidb_terror::MysqlError> {
        self.lifecycle.lock().unwrap().finished += 1;
        Ok(())
    }

    fn close(&mut self) -> Result<(), tidb_terror::MysqlError> {
        self.lifecycle.lock().unwrap().closed += 1;
        Ok(())
    }
}

struct Session {
    queries: Arc<Mutex<Vec<String>>>,
    lifecycle: Arc<Mutex<Lifecycle>>,
}

impl QuerySession for Session {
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
        if sql.starts_with("use ") {
            return Err(MysqlError::unknown("the fixture has no database"));
        }
        self.queries.lock().unwrap().push(sql.to_owned());
        Ok(Some(QueryResult::new(Box::new(Rows {
            rows: [
                vec![Datum::Int(-11), Datum::Int(7)],
                vec![Datum::Int(25), Datum::Int(8)],
            ]
            .into(),
            lifecycle: Arc::clone(&self.lifecycle),
        }))))
    }
}

struct Factory {
    queries: Arc<Mutex<Vec<String>>>,
    lifecycle: Arc<Mutex<Lifecycle>>,
}

impl QuerySessionFactory for Factory {
    type Session = Session;

    fn open_session(&self, _context: SessionContext) -> Result<Self::Session, MysqlError> {
        Ok(Session {
            queries: Arc::clone(&self.queries),
            lifecycle: Arc::clone(&self.lifecycle),
        })
    }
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

fn handshake_salt(initial: &[u8]) -> [u8; 20] {
    assert_eq!(initial[0], 10);
    let version_end = initial[1..]
        .iter()
        .position(|byte| *byte == 0)
        .map(|offset| offset + 1)
        .unwrap();
    let first = version_end + 1 + 4;
    let second = first + 8 + 1 + 2 + 1 + 2 + 2 + 1 + 10;
    let mut salt = [0; 20];
    salt[..8].copy_from_slice(&initial[first..first + 8]);
    salt[8..].copy_from_slice(&initial[second..second + 12]);
    salt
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

fn authenticate(
    client: &mut TcpStream,
    reader: &mut PacketReader<TcpStream>,
    user: &str,
    password: &[u8],
) {
    authenticate_with_eof_mode(client, reader, user, password, true);
}

fn authenticate_with_eof_mode(
    client: &mut TcpStream,
    reader: &mut PacketReader<TcpStream>,
    user: &str,
    password: &[u8],
    deprecate_eof: bool,
) {
    authenticate_with_options(client, reader, user, password, deprecate_eof, false);
}

fn authenticate_with_options(
    client: &mut TcpStream,
    reader: &mut PacketReader<TcpStream>,
    user: &str,
    password: &[u8],
    deprecate_eof: bool,
    local_files: bool,
) {
    reader.set_sequence(0);
    let initial = reader.read_packet().unwrap();
    let salt = handshake_salt(&initial);
    let version_end = initial[1..]
        .iter()
        .position(|byte| *byte == 0)
        .map(|offset| offset + 1)
        .unwrap();
    assert_eq!(initial[version_end + 16], 46);

    let mut capabilities =
        CLIENT_PROTOCOL_41 | CLIENT_SECURE_CONNECTION | CLIENT_PLUGIN_AUTH | CLIENT_CONNECT_ATTRS;
    if deprecate_eof {
        capabilities |= CLIENT_DEPRECATE_EOF;
    }
    if local_files {
        capabilities |= CLIENT_LOCAL_FILES;
    }
    let mut response = Vec::new();
    response.extend_from_slice(&capabilities.to_le_bytes());
    response.extend_from_slice(&(DEFAULT_MAX_ALLOWED_PACKET as u32).to_le_bytes());
    response.push(46);
    response.extend_from_slice(&[0; 23]);
    response.extend_from_slice(user.as_bytes());
    response.push(0);
    let auth = native_response(password, &salt);
    response.push(u8::try_from(auth.len()).unwrap());
    response.extend_from_slice(&auth);
    response.extend_from_slice(b"mysql_native_password\0");
    response.push(0); // zero connection attributes
    write_packet(client, 1, &response);
}

fn read_length_encoded_string<'a>(packet: &mut &'a [u8]) -> &'a [u8] {
    let length = usize::from(packet[0]);
    assert!(length < 0xfb, "test metadata uses one-byte lengths");
    *packet = &packet[1..];
    let (value, remaining) = packet.split_at(length);
    *packet = remaining;
    value
}

fn assert_column_packet(packet: &[u8], name: &[u8], org_name: &[u8], flags: u16) {
    let mut remaining = packet;
    assert_eq!(read_length_encoded_string(&mut remaining), b"def");
    assert_eq!(read_length_encoded_string(&mut remaining), b"campaign20");
    assert_eq!(read_length_encoded_string(&mut remaining), b"rows");
    assert_eq!(read_length_encoded_string(&mut remaining), b"rows");
    assert_eq!(read_length_encoded_string(&mut remaining), name);
    assert_eq!(read_length_encoded_string(&mut remaining), org_name);
    assert_eq!(remaining[0], 0x0c);
    assert_eq!(u16::from_le_bytes([remaining[1], remaining[2]]), 63);
    assert_eq!(remaining[7], TYPE_LONGLONG);
    assert_eq!(u16::from_le_bytes([remaining[8], remaining[9]]), flags);
}

fn assert_mysql_error(packet: &[u8], code: u16, state: &[u8; 5]) {
    assert_eq!(packet.first(), Some(&0xff), "ERR packet: {packet:?}");
    assert_eq!(u16::from_le_bytes([packet[1], packet[2]]), code);
    assert_eq!(&packet[3..4], b"#");
    assert_eq!(&packet[4..9], state);
}

/// Go answers its plain MySQL errors as unknown ones with their whole text.
fn assert_cursor_is_not_open(packet: &[u8]) {
    assert_mysql_error(packet, 1105, b"HY000");
    assert_eq!(&packet[9..], b"ERROR 1326 (24000): Cursor is not open");
}

struct LocalInfileSession {
    received: Arc<Mutex<Vec<u8>>>,
    /// The client path the last LOAD STATS parked.
    parked: Option<String>,
}

impl QuerySession for LocalInfileSession {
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
        // Go `LoadStatsExec` parks the client path; no result set.
        if sql != "LOAD STATS 'client/stats.json'" {
            return Err(MysqlError::unknown(
                "only LOAD STATS is part of this test",
            ));
        }
        self.parked = Some("client/stats.json".to_owned());
        Ok(None)
    }

    fn take_local_infile_request(&mut self) -> Option<String> {
        self.parked.clone()
    }

    fn finish_local_infile(
        &mut self,
        file: std::sync::Arc<dyn tidb_executor::load_data::LoadDataReaderBuilder>,
    ) -> Result<(), MysqlError> {
        let path = self.parked.take().expect("a parked request");
        let mut file = file.build(&path).expect("the request is sent");
        let mut buf = [0; 1024];
        loop {
            let n = std::io::Read::read(&mut file, &mut buf).expect("the client's file");
            if n == 0 {
                break;
            }
            self.received.lock().unwrap().extend_from_slice(&buf[..n]);
        }
        Ok(())
    }
}

struct LocalInfileFactory {
    received: Arc<Mutex<Vec<u8>>>,
}

impl QuerySessionFactory for LocalInfileFactory {
    type Session = LocalInfileSession;

    fn open_session(&self, _context: SessionContext) -> Result<Self::Session, MysqlError> {
        Ok(LocalInfileSession {
            received: Arc::clone(&self.received),
            parked: None,
        })
    }
}

#[test]
fn load_stats_uses_client_local_infile_packets() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let received = Arc::new(Mutex::new(Vec::new()));
    let worker_received = Arc::clone(&received);
    let tracker = Arc::new(ConnectionTracker::default());
    let worker_tracker = Arc::clone(&tracker);
    let worker = std::thread::spawn(move || {
        let (stream, peer_addr) = listener.accept().unwrap();
        serve_mysql_connection(
            stream,
            peer_addr,
            ConnectionCancellation::default(),
            &LocalInfileFactory {
                received: worker_received,
            },
            &users(),
            &worker_tracker,
            DEFAULT_MAX_ALLOWED_PACKET,
        )
        .unwrap()
    });

    let mut client = TcpStream::connect(address).unwrap();
    let read_side = client.try_clone().unwrap();
    let mut reader = PacketReader::new(read_side);
    authenticate_with_options(&mut client, &mut reader, "alice", b"secret", true, true);
    reader.set_sequence(2);
    assert_eq!(reader.read_packet().unwrap()[0], 0);

    let mut query = vec![ComQuery];
    query.extend_from_slice(b"LOAD STATS 'client/stats.json'");
    write_packet(&mut client, 0, &query);
    reader.set_sequence(1);
    let request = reader.read_packet().unwrap();
    assert_eq!(request[0], 0xfb);
    assert_eq!(&request[1..], b"client/stats.json");
    // Go pipes each packet into the statement as it arrives.
    write_packet(&mut client, 2, br#"{"database_name":"#);
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    while received.lock().unwrap().as_slice() != br#"{"database_name":"# {
        assert!(std::time::Instant::now() < deadline, "the first packet waits for the whole file");
        std::thread::sleep(std::time::Duration::from_millis(1));
    }
    write_packet(&mut client, 3, br#""test"}"#);
    write_packet(&mut client, 4, &[]);
    reader.set_sequence(5);
    assert_eq!(reader.read_packet().unwrap()[0], 0);
    assert_eq!(
        received.lock().unwrap().as_slice(),
        br#"{"database_name":"test"}"#
    );

    write_packet(&mut client, 0, &[ComQuit]);
    drop(client);
    assert_eq!(worker.join().unwrap().exit, ConnectionExit::Quit);
}

#[test]
fn load_stats_requires_client_local_files() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let received = Arc::new(Mutex::new(Vec::new()));
    let worker_received = Arc::clone(&received);
    let tracker = Arc::new(ConnectionTracker::default());
    let worker_tracker = Arc::clone(&tracker);
    let worker = std::thread::spawn(move || {
        let (stream, peer_addr) = listener.accept().unwrap();
        serve_mysql_connection(
            stream,
            peer_addr,
            ConnectionCancellation::default(),
            &LocalInfileFactory {
                received: worker_received,
            },
            &users(),
            &worker_tracker,
            DEFAULT_MAX_ALLOWED_PACKET,
        )
        .unwrap()
    });

    let mut client = TcpStream::connect(address).unwrap();
    let read_side = client.try_clone().unwrap();
    let mut reader = PacketReader::new(read_side);
    authenticate(&mut client, &mut reader, "alice", b"secret");
    reader.set_sequence(2);
    assert_eq!(reader.read_packet().unwrap()[0], 0);

    let mut query = vec![ComQuery];
    query.extend_from_slice(b"LOAD STATS 'client/stats.json'");
    write_packet(&mut client, 0, &query);
    reader.set_sequence(1);
    let error = reader.read_packet().unwrap();
    assert_mysql_error(&error, 1148, b"42000");
    // Go `preprocessLoadDataLocal` refuses LOAD DATA LOCAL before it runs.
    let mut query = vec![ComQuery];
    query.extend_from_slice(b"LOAD DATA LOCAL INFILE 'x' INTO TABLE missing");
    write_packet(&mut client, 0, &query);
    reader.set_sequence(1);
    let error = reader.read_packet().unwrap();
    assert_mysql_error(&error, 1148, b"42000");
    assert_eq!(
        &error[9..],
        b"The used command is not allowed with this MySQL version"
    );
    assert!(received.lock().unwrap().is_empty());

    write_packet(&mut client, 0, &[ComQuit]);
    drop(client);
    assert_eq!(worker.join().unwrap().exit, ConnectionExit::Quit);
}

fn prepared_balance_column() -> ResultFieldMetadata {
    ResultFieldMetadata {
        schema: "campaign27".into(),
        table: "rows".into(),
        org_table: "rows".into(),
        name: "balance".into(),
        org_name: "balance".into(),
        empty_org_name: false,
        field_type: ResultFieldTypeMetadata {
            code: FieldTypeCode::LongLong,
            flags: 0x0001,
            flen: Some(20),
            decimal: Some(0),
            collation: tidb_charset::Collation::Binary,
        },
    }
}

struct SnapshotLease {
    lifecycle: Arc<Mutex<Lifecycle>>,
}

impl Drop for SnapshotLease {
    fn drop(&mut self) {
        self.lifecycle.lock().unwrap().snapshot_released += 1;
    }
}

struct PreparedRows {
    value: Option<i64>,
    lifecycle: Arc<Mutex<Lifecycle>>,
    _snapshot: SnapshotLease,
}

impl ResultSetSource for PreparedRows {
    fn new_chunk(&self) -> Chunk {
        Chunk::new(self.field_types(), 8, 8)
    }

    fn field_types(&self) -> &[tidb_datatype::FieldType] {
        bigint()
    }

    fn next_chunk(&mut self, chunk: &mut Chunk) -> Result<(), tidb_terror::MysqlError> {
        self.lifecycle.lock().unwrap().next_batches += 1;
        fill(chunk, self.value.take().map(|value| vec![Datum::Int(value)]));
        Ok(())
    }

    fn fields(&mut self) -> Result<Vec<ResultFieldMetadata>, tidb_terror::MysqlError> {
        Ok(vec![prepared_balance_column()])
    }

    fn finish(&mut self) -> Result<(), tidb_terror::MysqlError> {
        self.lifecycle.lock().unwrap().finished += 1;
        Ok(())
    }

    fn close(&mut self) -> Result<(), tidb_terror::MysqlError> {
        self.lifecycle.lock().unwrap().closed += 1;
        Ok(())
    }
}

impl Drop for PreparedRows {
    fn drop(&mut self) {
        self.lifecycle.lock().unwrap().source_dropped += 1;
    }
}

struct PreparedSession {
    executed_parameters: Arc<Mutex<Vec<i64>>>,
    lifecycle: Arc<Mutex<Lifecycle>>,
    affected_rows: u64,
}

impl QuerySession for PreparedSession {
    fn affected_rows(&self) -> u64 {
        self.affected_rows
    }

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
        Err(MysqlError::unknown(
            "text execution is not part of this test",
        ))
    }

    // Every prepared statement runs through the session's general path, the
    // one Go has (`ExecutePreparedStmt`); this fake answers it without a
    // planner so the test owns the wire contract rather than storage behavior.
    fn prepare_general(&mut self, sql: &str) -> Result<PreparedGeneral, MysqlError> {
        let markers = sql.matches('?').count();
        let columns = if sql.trim_start().to_ascii_uppercase().starts_with("SELECT") {
            vec![prepared_balance_column()]
        } else {
            Vec::new()
        };
        Ok(PreparedGeneral::new(sql.to_owned(), markers, columns))
    }

    fn execute_general<'a>(
        &'a mut self,
        statement: &PreparedGeneral,
        values: &[tidb_param::PreparedValue],
    ) -> Result<GeneralExecuteOutcome<'a>, MysqlError> {
        let mut integers = Vec::with_capacity(values.len());
        for value in values {
            let tidb_param::PreparedValue::SignedLongLong(value) = value else {
                return Err(MysqlError::unknown("expected signed integer parameters"));
            };
            integers.push(*value);
        }
        self.executed_parameters
            .lock()
            .unwrap()
            .extend(integers.iter().copied());
        if statement.result_fields().is_empty() {
            self.affected_rows = 1;
            return Ok(GeneralExecuteOutcome::Write(WriteOutcome {
                affected_rows: 1,
                last_insert_id: 0,
            }));
        }
        let [value] = integers.as_slice() else {
            return Err(MysqlError::unknown("expected one prepared value"));
        };
        let authority = ResultMaterializationAuthority::new(
            StatementMemory::new(-1, OomAction::Cancel, 1).with_tmp_storage_on_oom(false),
            8,
            8,
        );
        Ok(GeneralExecuteOutcome::Rows(
            QueryResult::new(Box::new(PreparedRows {
                value: Some(*value + 100),
                lifecycle: Arc::clone(&self.lifecycle),
                _snapshot: SnapshotLease {
                    lifecycle: Arc::clone(&self.lifecycle),
                },
            }))
            .with_statement_status(0, self.wire_status())
            .with_cursor_materialization(vec![FieldType::new(FieldTypeCode::LongLong)], authority),
        ))
    }

    fn wire_status(&self) -> WireStatus {
        WireStatus::AUTOCOMMIT.with(SERVER_STATUS_IN_TRANS)
    }
}

struct PreparedFactory {
    executed_parameters: Arc<Mutex<Vec<i64>>>,
    lifecycle: Arc<Mutex<Lifecycle>>,
}

impl QuerySessionFactory for PreparedFactory {
    type Session = PreparedSession;

    fn open_session(&self, _context: SessionContext) -> Result<Self::Session, MysqlError> {
        Ok(PreparedSession {
            executed_parameters: Arc::clone(&self.executed_parameters),
            lifecycle: Arc::clone(&self.lifecycle),
            affected_rows: 0,
        })
    }
}

struct CursorEncodingRows {
    emitted: bool,
    lifecycle: Arc<Mutex<Lifecycle>>,
}

impl ResultSetSource for CursorEncodingRows {
    fn new_chunk(&self) -> Chunk {
        Chunk::new(self.field_types(), 8, 8)
    }

    fn field_types(&self) -> &[tidb_datatype::FieldType] {
        varchar()
    }

    fn next_chunk(&mut self, chunk: &mut Chunk) -> Result<(), tidb_terror::MysqlError> {
        let row = (!std::mem::replace(&mut self.emitted, true))
            .then(|| vec![Datum::Bytes(b"not-an-integer".to_vec())]);
        fill(chunk, row);
        Ok(())
    }

    fn fields(&mut self) -> Result<Vec<ResultFieldMetadata>, tidb_terror::MysqlError> {
        // The rows materialize, and no binary row can be written of them.
        let mut column = prepared_balance_column();
        column.field_type.code = FieldTypeCode::Geometry;
        Ok(vec![column])
    }

    fn finish(&mut self) -> Result<(), tidb_terror::MysqlError> {
        self.lifecycle.lock().unwrap().finished += 1;
        Ok(())
    }

    fn close(&mut self) -> Result<(), tidb_terror::MysqlError> {
        self.lifecycle.lock().unwrap().closed += 1;
        Ok(())
    }
}

struct CursorEncodingSession {
    lifecycle: Arc<Mutex<Lifecycle>>,
}

impl QuerySession for CursorEncodingSession {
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
        Err(MysqlError::unknown(
            "text execution is not part of this test",
        ))
    }

    fn prepare_general(&mut self, sql: &str) -> Result<PreparedGeneral, MysqlError> {
        Ok(PreparedGeneral::new(
            sql.to_owned(),
            0,
            vec![prepared_balance_column()],
        ))
    }

    fn execute_general<'a>(
        &'a mut self,
        _statement: &PreparedGeneral,
        _values: &[tidb_param::PreparedValue],
    ) -> Result<GeneralExecuteOutcome<'a>, MysqlError> {
        let field = FieldType::new(FieldTypeCode::Varchar);
        let authority = ResultMaterializationAuthority::new(
            StatementMemory::new(-1, OomAction::Cancel, 1).with_tmp_storage_on_oom(false),
            8,
            8,
        );
        Ok(GeneralExecuteOutcome::Rows(
            QueryResult::new(Box::new(CursorEncodingRows {
                emitted: false,
                lifecycle: Arc::clone(&self.lifecycle),
            }))
            .with_cursor_materialization(vec![field], authority),
        ))
    }
}

struct CursorEncodingFactory {
    lifecycle: Arc<Mutex<Lifecycle>>,
}

impl QuerySessionFactory for CursorEncodingFactory {
    type Session = CursorEncodingSession;

    fn open_session(&self, _context: SessionContext) -> Result<Self::Session, MysqlError> {
        Ok(CursorEncodingSession {
            lifecycle: Arc::clone(&self.lifecycle),
        })
    }
}

#[test]
fn cursor_fetch_encoding_error_resets_cursor_atomically() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let lifecycle = Arc::new(Mutex::new(Lifecycle::default()));
    let worker_lifecycle = Arc::clone(&lifecycle);
    let tracker = Arc::new(ConnectionTracker::default());
    let worker_tracker = Arc::clone(&tracker);
    let worker = std::thread::spawn(move || {
        let (stream, peer_addr) = listener.accept().unwrap();
        serve_mysql_connection(
            stream,
            peer_addr,
            ConnectionCancellation::default(),
            &CursorEncodingFactory {
                lifecycle: worker_lifecycle,
            },
            &users(),
            &worker_tracker,
            DEFAULT_MAX_ALLOWED_PACKET,
        )
        .unwrap()
    });

    let mut client = TcpStream::connect(address).unwrap();
    let read_side = client.try_clone().unwrap();
    let mut reader = PacketReader::new(read_side);
    authenticate(&mut client, &mut reader, "alice", b"secret");
    reader.set_sequence(2);
    assert_eq!(reader.read_packet().unwrap()[0], 0);

    let mut prepare = vec![ComStmtPrepare];
    prepare.extend_from_slice(b"SELECT broken_cursor_value");
    write_packet(&mut client, 0, &prepare);
    reader.set_sequence(1);
    let prepared = reader.read_packet().unwrap();
    assert_eq!(prepared[0], 0);
    assert_eq!(u16::from_le_bytes([prepared[5], prepared[6]]), 1);
    assert_eq!(u16::from_le_bytes([prepared[7], prepared[8]]), 0);
    let statement_id = u32::from_le_bytes(prepared[1..5].try_into().unwrap());
    assert_ne!(reader.read_packet().unwrap()[0], 0xff);

    let mut execute = vec![ComStmtExecute];
    execute.extend_from_slice(&statement_id.to_le_bytes());
    execute.push(1); // CURSOR_TYPE_READ_ONLY
    execute.extend_from_slice(&1_u32.to_le_bytes());
    write_packet(&mut client, 0, &execute);
    reader.set_sequence(1);
    assert_eq!(reader.read_packet().unwrap(), [1]);
    assert_ne!(reader.read_packet().unwrap()[0], 0xff);
    assert_eq!(reader.read_packet().unwrap()[0], 0xfe);

    let mut fetch = vec![ComStmtFetch];
    fetch.extend_from_slice(&statement_id.to_le_bytes());
    fetch.extend_from_slice(&1_u32.to_le_bytes());
    write_packet(&mut client, 0, &fetch);
    reader.set_sequence(1);
    assert_mysql_error(&reader.read_packet().unwrap(), tidb_errno::errcode::ErrInvalidType, b"HY000");

    write_packet(&mut client, 0, &fetch);
    reader.set_sequence(1);
    assert_cursor_is_not_open(&reader.read_packet().unwrap());
    assert_eq!(lifecycle.lock().unwrap().finished, 1);
    assert_eq!(lifecycle.lock().unwrap().closed, 1);

    write_packet(&mut client, 0, &[ComQuit]);
    drop(client);
    assert_eq!(worker.join().unwrap().exit, ConnectionExit::Quit);
}

struct CursorReaderFailureRows {
    rows: VecDeque<Vec<Datum>>,
    lifecycle: Arc<Mutex<Lifecycle>>,
    spill_path: PathBuf,
}

impl ResultSetSource for CursorReaderFailureRows {
    fn new_chunk(&self) -> Chunk {
        Chunk::new(self.field_types(), 8, 8)
    }

    fn field_types(&self) -> &[tidb_datatype::FieldType] {
        varchar()
    }

    fn next_chunk(&mut self, chunk: &mut Chunk) -> Result<(), tidb_terror::MysqlError> {
        fill(chunk, self.rows.pop_front());
        Ok(())
    }

    fn fields(&mut self) -> Result<Vec<ResultFieldMetadata>, tidb_terror::MysqlError> {
        Ok(vec![ResultFieldMetadata {
            schema: "test".into(),
            table: "reader_failure".into(),
            org_table: "reader_failure".into(),
            name: "v".into(),
            org_name: "v".into(),
            empty_org_name: false,
            field_type: ResultFieldTypeMetadata {
                code: FieldTypeCode::Blob,
                flags: 0,
                flen: Some(4096),
                decimal: Some(0),
                collation: tidb_charset::Collation::Binary,
            },
        }])
    }

    fn finish(&mut self) -> Result<(), tidb_terror::MysqlError> {
        self.lifecycle.lock().unwrap().finished += 1;
        Ok(())
    }

    fn close(&mut self) -> Result<(), tidb_terror::MysqlError> {
        self.lifecycle.lock().unwrap().closed += 1;
        let data_path = fs::read_dir(&self.spill_path)
            .map_err(|error| error.to_string())?
            .filter_map(Result::ok)
            .find_map(|entry| {
                let name = entry.file_name();
                let name = name.to_string_lossy();
                (name.contains("chunk.DataInDiskByRows") && !name.contains("Offset"))
                    .then(|| entry.path())
            })
            .ok_or_else(|| "cursor did not create a row spill file".to_owned())?;
        fs::OpenOptions::new()
            .write(true)
            .open(&data_path)
            .map_err(|error| format!("open {}: {error}", data_path.display()))?
            .set_len(1024)
            .map_err(|error| {
                tidb_terror::MysqlError::unknown(format!(
                    "truncate {}: {error}",
                    data_path.display()
                ))
            })
    }
}

struct CursorReaderFailureSession {
    lifecycle: Arc<Mutex<Lifecycle>>,
    storage: Arc<SpillStorage>,
    spill_path: PathBuf,
}

impl QuerySession for CursorReaderFailureSession {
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
        Err(MysqlError::unknown(
            "text execution is not part of this test",
        ))
    }

    fn prepare_general(&mut self, sql: &str) -> Result<PreparedGeneral, MysqlError> {
        Ok(PreparedGeneral::new(
            sql.to_owned(),
            0,
            vec![ResultFieldMetadata {
                schema: "test".into(),
                table: "reader_failure".into(),
                org_table: "reader_failure".into(),
                name: "v".into(),
                org_name: "v".into(),
                empty_org_name: false,
                field_type: ResultFieldTypeMetadata {
                    code: FieldTypeCode::Blob,
                    flags: 0,
                    flen: Some(4096),
                    decimal: Some(0),
                    collation: tidb_charset::Collation::Binary,
                },
            }],
        ))
    }

    fn execute_general<'a>(
        &'a mut self,
        _statement: &PreparedGeneral,
        _values: &[tidb_param::PreparedValue],
    ) -> Result<GeneralExecuteOutcome<'a>, MysqlError> {
        let field = FieldType::new(FieldTypeCode::Varchar).with_flen(4096);
        let memory = StatementMemory::new(1, OomAction::Cancel, 9)
            .with_spill_storage(Arc::clone(&self.storage))
            .with_tmp_storage_on_oom(true);
        let authority = ResultMaterializationAuthority::new(memory, 2, 8);
        let rows = (0..32)
            .map(|value| vec![Datum::Bytes(vec![value; 2048])])
            .collect();
        Ok(GeneralExecuteOutcome::Rows(
            QueryResult::new(Box::new(CursorReaderFailureRows {
                rows,
                lifecycle: Arc::clone(&self.lifecycle),
                spill_path: self.spill_path.clone(),
            }))
            .with_cursor_materialization(vec![field], authority),
        ))
    }
}

struct CursorReaderFailureFactory {
    lifecycle: Arc<Mutex<Lifecycle>>,
    storage: Arc<SpillStorage>,
    spill_path: PathBuf,
}

impl QuerySessionFactory for CursorReaderFailureFactory {
    type Session = CursorReaderFailureSession;

    fn open_session(&self, _context: SessionContext) -> Result<Self::Session, MysqlError> {
        Ok(CursorReaderFailureSession {
            lifecycle: Arc::clone(&self.lifecycle),
            storage: Arc::clone(&self.storage),
            spill_path: self.spill_path.clone(),
        })
    }
}

#[test]
fn cursor_reader_error_is_reported_by_fetch_and_closes_cursor() {
    let spill_path =
        std::env::temp_dir().join(format!("tidb_cursor_reader_failure_{}", std::process::id()));
    let _ = fs::remove_dir_all(&spill_path);
    let storage = Arc::new(
        SpillStorage::open(SpillStorageSpec {
            path: spill_path.clone(),
            quota_bytes: -1,
            encryption: SpillEncryptionMethod::Plaintext,
        })
        .expect("isolated cursor spill authority"),
    );
    let lifecycle = Arc::new(Mutex::new(Lifecycle::default()));
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let worker_lifecycle = Arc::clone(&lifecycle);
    let worker_storage = Arc::clone(&storage);
    let worker_spill_path = spill_path.clone();
    let tracker = Arc::new(ConnectionTracker::default());
    let worker_tracker = Arc::clone(&tracker);
    let worker = std::thread::spawn(move || {
        let (stream, peer_addr) = listener.accept().unwrap();
        serve_mysql_connection(
            stream,
            peer_addr,
            ConnectionCancellation::default(),
            &CursorReaderFailureFactory {
                lifecycle: worker_lifecycle,
                storage: worker_storage,
                spill_path: worker_spill_path,
            },
            &users(),
            &worker_tracker,
            DEFAULT_MAX_ALLOWED_PACKET,
        )
        .unwrap()
    });

    let mut client = TcpStream::connect(address).unwrap();
    let read_side = client.try_clone().unwrap();
    let mut reader = PacketReader::new(read_side);
    authenticate(&mut client, &mut reader, "alice", b"secret");
    reader.set_sequence(2);
    assert_eq!(reader.read_packet().unwrap()[0], 0);

    let mut prepare = vec![ComStmtPrepare];
    prepare.extend_from_slice(b"SELECT broken_cursor_reader");
    write_packet(&mut client, 0, &prepare);
    reader.set_sequence(1);
    let prepared = reader.read_packet().unwrap();
    let statement_id = u32::from_le_bytes(prepared[1..5].try_into().unwrap());
    assert_ne!(reader.read_packet().unwrap()[0], 0xff);

    let mut execute = vec![ComStmtExecute];
    execute.extend_from_slice(&statement_id.to_le_bytes());
    execute.push(1); // CURSOR_TYPE_READ_ONLY
    execute.extend_from_slice(&1_u32.to_le_bytes());
    write_packet(&mut client, 0, &execute);
    reader.set_sequence(1);
    assert_eq!(reader.read_packet().unwrap(), [1]);
    assert_ne!(reader.read_packet().unwrap()[0], 0xff);
    assert_eq!(reader.read_packet().unwrap()[0], 0xfe);
    assert!(storage.global_tracker().bytes_consumed() > 0);

    let mut fetch = vec![ComStmtFetch];
    fetch.extend_from_slice(&statement_id.to_le_bytes());
    fetch.extend_from_slice(&1_u32.to_le_bytes());
    write_packet(&mut client, 0, &fetch);
    reader.set_sequence(1);
    assert_mysql_error(&reader.read_packet().unwrap(), 1105, b"HY000");

    write_packet(&mut client, 0, &fetch);
    reader.set_sequence(1);
    assert_cursor_is_not_open(&reader.read_packet().unwrap());
    assert_eq!(storage.global_tracker().bytes_consumed(), 0);
    assert_eq!(
        fs::read_dir(&spill_path)
            .unwrap()
            .filter_map(Result::ok)
            .filter(|entry| entry.file_name() != "_dir.lock")
            .count(),
        0
    );
    assert_eq!(lifecycle.lock().unwrap().finished, 1);
    assert_eq!(lifecycle.lock().unwrap().closed, 1);

    write_packet(&mut client, 0, &[ComQuit]);
    drop(client);
    assert_eq!(worker.join().unwrap().exit, ConnectionExit::Quit);
    drop(storage);
    fs::remove_dir_all(spill_path).unwrap();
}

fn prepare_statement(client: &mut TcpStream, reader: &mut PacketReader<TcpStream>) -> u32 {
    prepare_statement_with_eof_mode(client, reader, true)
}

fn prepare_statement_with_eof_mode(
    client: &mut TcpStream,
    reader: &mut PacketReader<TcpStream>,
    deprecate_eof: bool,
) -> u32 {
    let mut command = vec![ComStmtPrepare];
    command.extend_from_slice(b"SELECT balance FROM campaign27.rows WHERE id = ?");
    write_packet(client, 0, &command);
    reader.set_sequence(1);
    let prepare_ok = reader.read_packet().unwrap();
    assert_eq!(prepare_ok[0], 0);
    assert_eq!(u16::from_le_bytes([prepare_ok[5], prepare_ok[6]]), 1);
    assert_eq!(u16::from_le_bytes([prepare_ok[7], prepare_ok[8]]), 1);
    let metadata_packets = if deprecate_eof { 2 } else { 4 };
    for _ in 0..metadata_packets {
        assert_ne!(reader.read_packet().unwrap()[0], 0xff);
    }
    u32::from_le_bytes(prepare_ok[1..5].try_into().unwrap())
}

fn prepared_execute_command(statement_id: u32, new_types: bool, value: i64) -> Vec<u8> {
    let mut command = vec![ComStmtExecute];
    command.extend_from_slice(&statement_id.to_le_bytes());
    command.push(0);
    command.extend_from_slice(&1_u32.to_le_bytes());
    command.push(0);
    command.push(u8::from(new_types));
    if new_types {
        command.extend_from_slice(&[TYPE_LONGLONG, 0]);
    }
    command.extend_from_slice(&value.to_le_bytes());
    command
}

fn open_prepared_point_cursor(
    client: &mut TcpStream,
    reader: &mut PacketReader<TcpStream>,
    statement_id: u32,
    new_types: bool,
    value: i64,
) -> u16 {
    let mut execute = prepared_execute_command(statement_id, new_types, value);
    execute[5] = 1; // CURSOR_TYPE_READ_ONLY
    write_packet(client, 0, &execute);
    reader.set_sequence(1);
    assert_eq!(reader.read_packet().unwrap(), [1]);
    assert_ne!(reader.read_packet().unwrap()[0], 0xff);
    let execute_end = reader.read_packet().unwrap();
    assert_eq!(
        execute_end[0], 0xfe,
        "cursor execute sends metadata only, not a row: {execute_end:?}"
    );
    assert_eq!(u16::from_le_bytes([execute_end[1], execute_end[2]]), 0);
    u16::from_le_bytes([execute_end[3], execute_end[4]])
}

fn assert_prepared_binary_result(reader: &mut PacketReader<TcpStream>, expected_value: i64) {
    reader.set_sequence(1);
    assert_eq!(reader.read_packet().unwrap(), [1]);
    assert_ne!(reader.read_packet().unwrap()[0], 0xff);
    let row = reader.read_packet().unwrap();
    assert_eq!(&row[..2], [0, 0]);
    assert_eq!(
        i64::from_le_bytes(row[2..10].try_into().unwrap()),
        expected_value
    );
    assert_eq!(reader.read_packet().unwrap()[0], 0xfe);
}

#[test]
fn a_prepared_write_answers_with_an_ok_packet_carrying_affected_rows() {
    // pkg/executor/test/seqtest/prepared_test.go:328 TestPreparedInsert
    // A write returns one OK packet and never a result set: the prepare
    // response must advertise one parameter per marker and zero result
    // columns, and the execute response must be OK with exact affected rows.
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let executed = Arc::new(Mutex::new(Vec::new()));
    let lifecycle = Arc::new(Mutex::new(Lifecycle::default()));
    let tracker = Arc::new(ConnectionTracker::default());
    let worker_executed = Arc::clone(&executed);
    let worker_lifecycle = Arc::clone(&lifecycle);
    let worker_tracker = Arc::clone(&tracker);
    let worker = std::thread::spawn(move || {
        let (stream, peer_addr) = listener.accept().unwrap();
        let factory = PreparedFactory {
            executed_parameters: worker_executed,
            lifecycle: worker_lifecycle,
        };
        serve_mysql_connection(
            stream,
            peer_addr,
            ConnectionCancellation::default(),
            &factory,
            &users(),
            &worker_tracker,
            DEFAULT_MAX_ALLOWED_PACKET,
        )
        .unwrap()
    });

    let mut client = TcpStream::connect(address).unwrap();
    let read_side = client.try_clone().unwrap();
    let mut reader = PacketReader::new(read_side);
    authenticate(&mut client, &mut reader, "alice", b"secret");
    reader.set_sequence(2);
    assert_eq!(reader.read_packet().unwrap()[0], 0);

    let mut command = vec![ComStmtPrepare];
    command.extend_from_slice(b"INSERT INTO campaign27.rows (id, balance) VALUES (?, ?)");
    write_packet(&mut client, 0, &command);
    reader.set_sequence(1);
    let prepare_ok = reader.read_packet().unwrap();
    assert_eq!(prepare_ok[0], 0);
    let statement_id = u32::from_le_bytes(prepare_ok[1..5].try_into().unwrap());
    assert_eq!(
        u16::from_le_bytes([prepare_ok[5], prepare_ok[6]]),
        0,
        "a write advertises no result columns"
    );
    assert_eq!(
        u16::from_le_bytes([prepare_ok[7], prepare_ok[8]]),
        2,
        "a write advertises one parameter per marker"
    );
    // Two parameter-definition packets and no result-column definitions at
    // all: a write has no result set to describe.
    assert_ne!(reader.read_packet().unwrap()[0], 0xff);
    assert_ne!(reader.read_packet().unwrap()[0], 0xff);

    let mut execute = vec![ComStmtExecute];
    execute.extend_from_slice(&statement_id.to_le_bytes());
    execute.push(0);
    execute.extend_from_slice(&1_u32.to_le_bytes());
    execute.push(0);
    execute.push(1);
    execute.extend_from_slice(&[TYPE_LONGLONG, 0, TYPE_LONGLONG, 0]);
    execute.extend_from_slice(&10_i64.to_le_bytes());
    execute.extend_from_slice(&100_i64.to_le_bytes());
    write_packet(&mut client, 0, &execute);
    reader.set_sequence(1);
    let ok = reader.read_packet().unwrap();
    assert_eq!(
        ok[0],
        0,
        "a prepared write answers with OK, not a result set; server said: {}",
        String::from_utf8_lossy(&ok)
    );
    assert_eq!(ok[1], 1, "exactly one row was affected");
    assert_eq!(*executed.lock().unwrap(), vec![10, 100]);

    write_packet(&mut client, 0, &[ComQuit]);
    let report = worker.join().unwrap();
    assert_eq!(report.exit, ConnectionExit::Quit);
    assert_eq!(
        report.commands.stmt_execute_successes, 1,
        "the write counts as exactly one successful execute"
    );
}

#[test]
fn real_tcp_connection_runs_handshake_query_ping_quit_and_exact_cleanup() {
    // pkg/server/conn_test.go:789 TestDispatchClientProtocol41
    // pkg/server/conn_test.go:909 TestQueryEndWithZero
    // pkg/server/conn_test.go:2479 TestCloseConn
    // pkg/server/conn_test.go:2518 TestConnAddMetrics
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let queries = Arc::new(Mutex::new(Vec::new()));
    let lifecycle = Arc::new(Mutex::new(Lifecycle::default()));
    let tracker = Arc::new(ConnectionTracker::default());
    let worker_queries = Arc::clone(&queries);
    let worker_lifecycle = Arc::clone(&lifecycle);
    let worker_tracker = Arc::clone(&tracker);
    let worker = std::thread::spawn(move || {
        let (stream, peer_addr) = listener.accept().unwrap();
        let factory = Factory {
            queries: worker_queries,
            lifecycle: worker_lifecycle,
        };
        serve_mysql_connection(
            stream,
            peer_addr,
            ConnectionCancellation::default(),
            &factory,
            &users(),
            &worker_tracker,
            DEFAULT_MAX_ALLOWED_PACKET,
        )
        .unwrap()
    });

    let mut client = TcpStream::connect(address).unwrap();
    let read_side = client.try_clone().unwrap();
    let mut reader = PacketReader::new(read_side);
    authenticate(&mut client, &mut reader, "alice", b"secret");
    reader.set_sequence(2);
    assert_eq!(reader.read_packet().unwrap()[0], 0);

    // pkg/server/internal/parse.StmtFetchCmd returns the plain
    // mysql.ErrMalformPacket for every non-eight-byte payload. Go's writeError
    // therefore reports the generic 1105 boundary, not ErrWrongArguments.
    write_packet(&mut client, 0, &[ComStmtFetch]);
    reader.set_sequence(1);
    let malformed_fetch = reader.read_packet().unwrap();
    assert_mysql_error(&malformed_fetch, 1105, b"HY000");
    assert!(malformed_fetch.ends_with(b"malform packet error"));

    write_packet(&mut client, 0, &[ComInitDB, b'x']);
    reader.set_sequence(1);
    assert_eq!(reader.read_packet().unwrap()[0], 0xff);

    let mut query = vec![ComQuery];
    query.extend_from_slice(b"select balance as amount, id from campaign20.rows\0\0");
    write_packet(&mut client, 0, &query);
    reader.set_sequence(1);
    let payloads = (0..6)
        .map(|_| reader.read_packet().unwrap())
        .collect::<Vec<_>>();
    assert_eq!(payloads[0].as_slice(), [2]);
    assert_column_packet(&payloads[1], b"amount", b"balance", 0x0001);
    assert_column_packet(&payloads[2], b"id", b"id", 0x0003);
    assert_eq!(payloads[3].as_slice(), b"\x03-11\x017");
    assert_eq!(payloads[4].as_slice(), b"\x0225\x018");
    assert_eq!(payloads[5][0], 0xfe);

    write_packet(&mut client, 0, &[ComPing]);
    reader.set_sequence(1);
    assert_eq!(reader.read_packet().unwrap()[0], 0);
    write_packet(&mut client, 0, &[ComQuit]);

    let report = worker.join().unwrap();
    assert_eq!(report.exit, ConnectionExit::Quit);
    assert_eq!(report.queries, 1);
    assert_eq!(report.commands.text_query_commands, 1);
    assert_eq!(report.commands.stmt_prepare_commands, 0);
    assert_eq!(report.commands.stmt_prepare_successes, 0);
    assert_eq!(report.commands.stmt_execute_commands, 0);
    assert_eq!(report.commands.stmt_execute_successes, 0);
    assert_eq!(report.commands.stmt_close_commands, 0);
    assert_eq!(
        queries.lock().unwrap().as_slice(),
        // Go's login seeds the handshake collation with `SetCollation`, not
        // a statement, so the client's query is the only one executed.
        ["select balance as amount, id from campaign20.rows\0"]
    );
    let lifecycle = lifecycle.lock().unwrap();
    assert_eq!(lifecycle.finished, 1);
    assert_eq!(lifecycle.closed, 1);
    assert_eq!(tracker.accepted(), 1);
    assert_eq!(tracker.completed(), 1);
    assert_eq!(tracker.active(), 0);
    assert_eq!(tracker.failed(), 0);
}

#[test]
fn malformed_handshake_response_uses_the_generic_protocol_error() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let queries = Arc::new(Mutex::new(Vec::new()));
    let lifecycle = Arc::new(Mutex::new(Lifecycle::default()));
    let tracker = Arc::new(ConnectionTracker::default());
    let worker_tracker = Arc::clone(&tracker);
    let worker = std::thread::spawn(move || {
        let (stream, peer_addr) = listener.accept().unwrap();
        serve_mysql_connection(
            stream,
            peer_addr,
            ConnectionCancellation::default(),
            &Factory { queries, lifecycle },
            &users(),
            &worker_tracker,
            DEFAULT_MAX_ALLOWED_PACKET,
        )
        .unwrap()
    });

    let mut client = TcpStream::connect(address).unwrap();
    let read_side = client.try_clone().unwrap();
    let mut reader = PacketReader::new(read_side);
    reader.set_sequence(0);
    let _initial = reader.read_packet().unwrap();

    let mut malformed = CLIENT_PROTOCOL_41.to_le_bytes().to_vec();
    malformed.extend_from_slice(&(DEFAULT_MAX_ALLOWED_PACKET as u32).to_le_bytes());
    malformed.push(46);
    malformed.extend_from_slice(&[0; 23]);
    malformed.extend_from_slice(b"unterminated-user");
    write_packet(&mut client, 1, &malformed);
    reader.set_sequence(2);
    let error = reader.read_packet().unwrap();
    // Go `writeError` leaves the SQL state out until the client's capabilities
    // are accepted, which a malformed response never gets to.
    assert_eq!(error, b"\xff\x51\x04malform packet error");

    drop(client);
    let report = worker.join().unwrap();
    assert_eq!(report.exit, ConnectionExit::AuthenticationRejected);
    assert_eq!(tracker.accepted(), 1);
    assert_eq!(tracker.completed(), 1);
    assert_eq!(tracker.active(), 0);
}

#[test]
fn handshake_without_protocol_41_uses_the_source_auth_mode_error() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let queries = Arc::new(Mutex::new(Vec::new()));
    let lifecycle = Arc::new(Mutex::new(Lifecycle::default()));
    let tracker = Arc::new(ConnectionTracker::default());
    let worker_tracker = Arc::clone(&tracker);
    let worker = std::thread::spawn(move || {
        let (stream, peer_addr) = listener.accept().unwrap();
        serve_mysql_connection(
            stream,
            peer_addr,
            ConnectionCancellation::default(),
            &Factory { queries, lifecycle },
            &users(),
            &worker_tracker,
            DEFAULT_MAX_ALLOWED_PACKET,
        )
        .unwrap()
    });

    let mut client = TcpStream::connect(address).unwrap();
    let read_side = client.try_clone().unwrap();
    let mut reader = PacketReader::new(read_side);
    reader.set_sequence(0);
    let _initial = reader.read_packet().unwrap();

    // Go rejects this from the two-byte capability prefix before parsing the
    // Response41 body. Since the client did not negotiate protocol 4.1, the
    // error packet uses the legacy shape without a SQLSTATE marker.
    let mut unsupported = 0_u32.to_le_bytes().to_vec();
    unsupported.extend_from_slice(&(DEFAULT_MAX_ALLOWED_PACKET as u32).to_le_bytes());
    unsupported.push(46);
    unsupported.extend_from_slice(&[0; 23]);
    unsupported.push(0);
    write_packet(&mut client, 1, &unsupported);
    reader.set_sequence(2);
    let error = reader.read_packet().unwrap();
    assert_eq!(error[0], 0xff);
    assert_eq!(u16::from_le_bytes(error[1..3].try_into().unwrap()), 1251);
    assert_eq!(
        &error[3..],
        b"Client does not support authentication protocol requested by server; consider upgrading MySQL client"
    );

    drop(client);
    let report = worker.join().unwrap();
    assert_eq!(report.exit, ConnectionExit::AuthenticationRejected);
    assert_eq!(tracker.accepted(), 1);
    assert_eq!(tracker.completed(), 1);
    assert_eq!(tracker.active(), 0);
}

#[test]
fn real_tcp_prepared_lifecycle_reports_exact_eight_binary_executes_and_type_reuse() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let executed_parameters = Arc::new(Mutex::new(Vec::new()));
    let lifecycle = Arc::new(Mutex::new(Lifecycle::default()));
    let tracker = Arc::new(ConnectionTracker::default());
    let worker_parameters = Arc::clone(&executed_parameters);
    let worker_lifecycle = Arc::clone(&lifecycle);
    let worker_tracker = Arc::clone(&tracker);
    let worker = std::thread::spawn(move || {
        let (stream, peer_addr) = listener.accept().unwrap();
        serve_mysql_connection(
            stream,
            peer_addr,
            ConnectionCancellation::default(),
            &PreparedFactory {
                executed_parameters: worker_parameters,
                lifecycle: worker_lifecycle,
            },
            &users(),
            &worker_tracker,
            DEFAULT_MAX_ALLOWED_PACKET,
        )
        .unwrap()
    });

    let mut client = TcpStream::connect(address).unwrap();
    let mut reader = PacketReader::new(client.try_clone().unwrap());
    authenticate(&mut client, &mut reader, "alice", b"secret");
    reader.set_sequence(2);
    assert_eq!(reader.read_packet().unwrap()[0], 0);

    let statement_id = prepare_statement(&mut client, &mut reader);
    for value in 1_i64..=8 {
        write_packet(
            &mut client,
            0,
            &prepared_execute_command(statement_id, value == 1, value),
        );
        assert_prepared_binary_result(&mut reader, value + 100);
        if value == 4 {
            // TiDBStatement.Reset clears the cursor and long-data buffers but
            // deliberately retains paramsType. The fifth execute keeps its
            // new-parameter-bound flag clear and must still decode as BIGINT.
            let mut reset = vec![ComStmtReset];
            reset.extend_from_slice(&statement_id.to_le_bytes());
            write_packet(&mut client, 0, &reset);
            reader.set_sequence(1);
            assert_eq!(reader.read_packet().unwrap()[0], 0);
        }
    }
    let mut close = vec![ComStmtClose];
    close.extend_from_slice(&statement_id.to_le_bytes());
    write_packet(&mut client, 0, &close);
    write_packet(&mut client, 0, &[ComQuit]);

    let report = worker.join().unwrap();
    assert_eq!(report.exit, ConnectionExit::Quit);
    assert_eq!(report.queries, 8);
    assert_eq!(report.commands.text_query_commands, 0);
    assert_eq!(report.commands.stmt_prepare_commands, 1);
    assert_eq!(report.commands.stmt_prepare_successes, 1);
    assert_eq!(report.commands.stmt_execute_commands, 8);
    assert_eq!(report.commands.stmt_execute_successes, 8);
    assert_eq!(report.commands.stmt_close_commands, 1);
    assert_eq!(
        executed_parameters.lock().unwrap().as_slice(),
        [1, 2, 3, 4, 5, 6, 7, 8]
    );
    let lifecycle = lifecycle.lock().unwrap();
    assert_eq!(lifecycle.finished, 8);
    assert_eq!(lifecycle.closed, 8);
    assert_eq!(tracker.accepted(), 1);
    assert_eq!(tracker.completed(), 1);
    assert_eq!(tracker.active(), 0);
    assert_eq!(tracker.failed(), 0);
}

fn assert_prepared_point_read_cursor_protocol(deprecate_eof: bool) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let executed_parameters = Arc::new(Mutex::new(Vec::new()));
    let lifecycle = Arc::new(Mutex::new(Lifecycle::default()));
    let tracker = Arc::new(ConnectionTracker::default());
    let worker_parameters = Arc::clone(&executed_parameters);
    let worker_lifecycle = Arc::clone(&lifecycle);
    let worker_tracker = Arc::clone(&tracker);
    let worker = std::thread::spawn(move || {
        let (stream, peer_addr) = listener.accept().unwrap();
        serve_mysql_connection(
            stream,
            peer_addr,
            ConnectionCancellation::default(),
            &PreparedFactory {
                executed_parameters: worker_parameters,
                lifecycle: worker_lifecycle,
            },
            &users(),
            &worker_tracker,
            DEFAULT_MAX_ALLOWED_PACKET,
        )
        .unwrap()
    });

    let mut client = TcpStream::connect(address).unwrap();
    let mut reader = PacketReader::new(client.try_clone().unwrap());
    authenticate_with_eof_mode(&mut client, &mut reader, "alice", b"secret", deprecate_eof);
    reader.set_sequence(2);
    assert_eq!(reader.read_packet().unwrap()[0], 0);

    let statement_id = prepare_statement_with_eof_mode(&mut client, &mut reader, deprecate_eof);
    assert_eq!(
        open_prepared_point_cursor(&mut client, &mut reader, statement_id, true, 7),
        0x0043,
        "execute advertises exactly IN_TRANS | AUTOCOMMIT | CURSOR_EXISTS"
    );
    assert_eq!(
        open_prepared_point_cursor(&mut client, &mut reader, statement_id, false, 8),
        0x0043,
        "replacement execute owns a fresh cursor"
    );

    let mut fetch = vec![ComStmtFetch];
    fetch.extend_from_slice(&statement_id.to_le_bytes());
    fetch.extend_from_slice(&1_u32.to_le_bytes());
    write_packet(&mut client, 0, &fetch);
    reader.set_sequence(1);
    let row = reader.read_packet().unwrap();
    assert_eq!(&row[..2], [0, 0]);
    assert_eq!(i64::from_le_bytes(row[2..10].try_into().unwrap()), 108);
    let fetch_end = reader.read_packet().unwrap();
    assert_eq!(fetch_end[0], 0xfe);
    assert_eq!(u16::from_le_bytes([fetch_end[1], fetch_end[2]]), 0);
    let fetch_status = u16::from_le_bytes([fetch_end[3], fetch_end[4]]);
    assert_eq!(
        fetch_status, 0x0083,
        "final fetch reports exactly IN_TRANS | AUTOCOMMIT | LAST_ROW_SENT"
    );

    write_packet(&mut client, 0, &fetch);
    reader.set_sequence(1);
    assert_cursor_is_not_open(&reader.read_packet().unwrap());

    assert_eq!(
        open_prepared_point_cursor(&mut client, &mut reader, statement_id, false, 9),
        0x0043,
    );
    let mut malformed = vec![ComStmtExecute];
    malformed.extend_from_slice(&statement_id.to_le_bytes());
    write_packet(&mut client, 0, &malformed);
    reader.set_sequence(1);
    // Go `handleStmtExecute`'s `len(data) < 9` gate answers the plain
    // `mysql.ErrMalformPacket` — 1105, not a coded statement error.
    assert_mysql_error(&reader.read_packet().unwrap(), 1105, b"HY000");
    // That gate comes before the statement is looked up, so its cursor stays.
    write_packet(&mut client, 0, &fetch);
    reader.set_sequence(1);
    let row = reader.read_packet().unwrap();
    assert_eq!(i64::from_le_bytes(row[2..10].try_into().unwrap()), 109);
    assert_eq!(reader.read_packet().unwrap()[0], 0xfe);

    assert_eq!(executed_parameters.lock().unwrap().as_slice(), [7, 8, 9]);
    assert_eq!(lifecycle.lock().unwrap().finished, 3);
    assert_eq!(lifecycle.lock().unwrap().closed, 3);

    write_packet(&mut client, 0, &[ComQuit]);
    drop(client);
    assert_eq!(worker.join().unwrap().exit, ConnectionExit::Quit);
}

#[test]
fn prepared_point_read_honors_read_only_cursor_protocol() {
    assert_prepared_point_read_cursor_protocol(true);
    assert_prepared_point_read_cursor_protocol(false);
}

#[test]
fn cursor_execute_releases_snapshot_before_fetch_and_fetch_uses_only_materialized_rows() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let executed_parameters = Arc::new(Mutex::new(Vec::new()));
    let lifecycle = Arc::new(Mutex::new(Lifecycle::default()));
    let tracker = Arc::new(ConnectionTracker::default());
    let worker_parameters = Arc::clone(&executed_parameters);
    let worker_lifecycle = Arc::clone(&lifecycle);
    let worker_tracker = Arc::clone(&tracker);
    let worker = std::thread::spawn(move || {
        let (stream, peer_addr) = listener.accept().unwrap();
        serve_mysql_connection(
            stream,
            peer_addr,
            ConnectionCancellation::default(),
            &PreparedFactory {
                executed_parameters: worker_parameters,
                lifecycle: worker_lifecycle,
            },
            &users(),
            &worker_tracker,
            DEFAULT_MAX_ALLOWED_PACKET,
        )
        .unwrap()
    });

    let mut client = TcpStream::connect(address).unwrap();
    let mut reader = PacketReader::new(client.try_clone().unwrap());
    authenticate(&mut client, &mut reader, "alice", b"secret");
    reader.set_sequence(2);
    assert_eq!(reader.read_packet().unwrap()[0], 0);

    let statement_id = prepare_statement(&mut client, &mut reader);
    assert_eq!(
        open_prepared_point_cursor(&mut client, &mut reader, statement_id, true, 7),
        0x0043,
    );

    // A PING roundtrip is the event-loop barrier after ComStmtExecute: the
    // worker has returned past `drop(result)` and installed the cursor, while
    // no FETCH has run. The storage source and snapshot lease must be gone.
    write_packet(&mut client, 0, &[ComPing]);
    reader.set_sequence(1);
    assert_eq!(reader.read_packet().unwrap()[0], 0);
    let before_fetch = {
        let lifecycle = lifecycle.lock().unwrap();
        assert_eq!(lifecycle.next_batches, 2, "the source was drained to EOF");
        assert_eq!(lifecycle.finished, 1);
        assert_eq!(lifecycle.closed, 1);
        assert_eq!(lifecycle.source_dropped, 1);
        assert_eq!(lifecycle.snapshot_released, 1);
        (
            lifecycle.next_batches,
            lifecycle.finished,
            lifecycle.closed,
            lifecycle.source_dropped,
            lifecycle.snapshot_released,
        )
    };

    let mut fetch = vec![ComStmtFetch];
    fetch.extend_from_slice(&statement_id.to_le_bytes());
    fetch.extend_from_slice(&1_u32.to_le_bytes());
    write_packet(&mut client, 0, &fetch);
    reader.set_sequence(1);
    let row = reader.read_packet().unwrap();
    assert_eq!(&row[..2], [0, 0]);
    assert_eq!(i64::from_le_bytes(row[2..10].try_into().unwrap()), 107);
    let fetch_end = reader.read_packet().unwrap();
    assert_eq!(fetch_end[0], 0xfe);
    assert_eq!(
        u16::from_le_bytes([fetch_end[3], fetch_end[4]]),
        0x0083,
        "the materialized row exhausted the cursor",
    );

    let after_fetch = {
        let lifecycle = lifecycle.lock().unwrap();
        (
            lifecycle.next_batches,
            lifecycle.finished,
            lifecycle.closed,
            lifecycle.source_dropped,
            lifecycle.snapshot_released,
        )
    };
    assert_eq!(after_fetch, before_fetch, "FETCH must not revisit storage");

    let mut close = vec![ComStmtClose];
    close.extend_from_slice(&statement_id.to_le_bytes());
    write_packet(&mut client, 0, &close);
    write_packet(&mut client, 0, &[ComQuit]);
    drop(client);
    assert_eq!(worker.join().unwrap().exit, ConnectionExit::Quit);
    assert_eq!(executed_parameters.lock().unwrap().as_slice(), [7]);
}

#[test]
fn real_tcp_malformed_prepared_execute_counts_command_without_success() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let executed_parameters = Arc::new(Mutex::new(Vec::new()));
    let lifecycle = Arc::new(Mutex::new(Lifecycle::default()));
    let tracker = Arc::new(ConnectionTracker::default());
    let worker_parameters = Arc::clone(&executed_parameters);
    let worker_lifecycle = Arc::clone(&lifecycle);
    let worker_tracker = Arc::clone(&tracker);
    let worker = std::thread::spawn(move || {
        let (stream, peer_addr) = listener.accept().unwrap();
        serve_mysql_connection(
            stream,
            peer_addr,
            ConnectionCancellation::default(),
            &PreparedFactory {
                executed_parameters: worker_parameters,
                lifecycle: worker_lifecycle,
            },
            &users(),
            &worker_tracker,
            DEFAULT_MAX_ALLOWED_PACKET,
        )
        .unwrap()
    });

    let mut client = TcpStream::connect(address).unwrap();
    let mut reader = PacketReader::new(client.try_clone().unwrap());
    authenticate(&mut client, &mut reader, "alice", b"secret");
    reader.set_sequence(2);
    assert_eq!(reader.read_packet().unwrap()[0], 0);

    let statement_id = prepare_statement(&mut client, &mut reader);
    let mut malformed = vec![ComStmtExecute];
    malformed.extend_from_slice(&statement_id.to_le_bytes());
    write_packet(&mut client, 0, &malformed);
    reader.set_sequence(1);
    let error = reader.read_packet().unwrap();
    assert_eq!(error[0], 0xff);
    // Go's `len(data) < 9` malformed execute is `mysql.ErrMalformPacket`,
    // an uncoded error the wire renders as 1105.
    assert_eq!(u16::from_le_bytes([error[1], error[2]]), 1105);
    write_packet(&mut client, 0, &[ComQuit]);

    let report = worker.join().unwrap();
    assert_eq!(report.exit, ConnectionExit::Quit);
    assert_eq!(report.queries, 0);
    assert_eq!(report.commands.text_query_commands, 0);
    assert_eq!(report.commands.stmt_prepare_commands, 1);
    assert_eq!(report.commands.stmt_prepare_successes, 1);
    assert_eq!(report.commands.stmt_execute_commands, 1);
    assert_eq!(report.commands.stmt_execute_successes, 0);
    assert_eq!(report.commands.stmt_close_commands, 0);
    assert!(executed_parameters.lock().unwrap().is_empty());
    let lifecycle = lifecycle.lock().unwrap();
    assert_eq!(lifecycle.finished, 0);
    assert_eq!(lifecycle.closed, 0);
    assert_eq!(tracker.accepted(), 1);
    assert_eq!(tracker.completed(), 1);
    assert_eq!(tracker.active(), 0);
    assert_eq!(tracker.failed(), 0);
}

struct RejectingSession;

impl QuerySession for RejectingSession {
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
        Err(MysqlError::new(1142, *b"42000", "read denied"))
    }
}

struct RejectingFactory;

impl QuerySessionFactory for RejectingFactory {
    type Session = RejectingSession;

    fn open_session(&self, _context: SessionContext) -> Result<Self::Session, MysqlError> {
        Ok(RejectingSession)
    }
}

#[test]
fn query_error_is_written_as_err_and_connection_remains_command_aligned() {
    // pkg/server/conn_test.go:789 TestDispatchClientProtocol41
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let tracker = Arc::new(ConnectionTracker::default());
    let worker_tracker = Arc::clone(&tracker);
    let worker = std::thread::spawn(move || {
        let (stream, peer_addr) = listener.accept().unwrap();
        serve_mysql_connection(
            stream,
            peer_addr,
            ConnectionCancellation::default(),
            &RejectingFactory,
            &users(),
            &worker_tracker,
            DEFAULT_MAX_ALLOWED_PACKET,
        )
        .unwrap()
    });

    let mut client = TcpStream::connect(address).unwrap();
    let mut reader = PacketReader::new(client.try_clone().unwrap());
    authenticate(&mut client, &mut reader, "alice", b"secret");
    reader.set_sequence(2);
    assert_eq!(reader.read_packet().unwrap()[0], 0);

    write_packet(&mut client, 0, &[ComQuery, b'x']);
    reader.set_sequence(1);
    let error = reader.read_packet().unwrap();
    assert_eq!(error[0], 0xff);
    assert_eq!(u16::from_le_bytes([error[1], error[2]]), 1142);
    assert_eq!(&error[4..9], b"42000");
    assert!(error.ends_with(b"read denied"));

    write_packet(&mut client, 0, &[ComPing]);
    reader.set_sequence(1);
    assert_eq!(reader.read_packet().unwrap()[0], 0);
    write_packet(&mut client, 0, &[ComQuit]);

    let report = worker.join().unwrap();
    assert_eq!(report.exit, ConnectionExit::Quit);
    assert_eq!(report.queries, 0);
    assert_eq!(report.commands.text_query_commands, 1);
    assert_eq!(tracker.active(), 0);
    assert_eq!(tracker.completed(), 1);
    assert_eq!(tracker.failed(), 0);
}

/// A wire fixture that owns only the transaction state machine:
/// `control_transaction` delegates to the same
/// classifier plus an open flag, and a text `execute` reports whether
/// a transaction is open — proving BEGIN/COMMIT change real session state rather
/// than merely painting an OK packet.
#[derive(Default)]
struct TransactionSession {
    /// Whether a `BEGIN` is open: the whole state this fixture owns.
    transaction_open: bool,
    /// Affected rows of the last statement answered with an OK packet.
    affected_rows: u64,
}

impl QuerySession for TransactionSession {
    /// The status word every OK packet of this session carries, read live off
    /// the transaction the session actually owns -- Go `cc.ctx.Status()`.
    fn wire_status(&self) -> WireStatus {
        WireStatus::autocommit_session(self.transaction_open)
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
        self.affected_rows = 0;
        if self.control_transaction(sql)?.is_some() {
            return Ok(None);
        }
        if let Some(outcome) = self.execute_write(sql)? {
            self.affected_rows = outcome.affected_rows;
            return Ok(None);
        }
        if self.transaction_open {
            return Err(MysqlError::unknown(
                "this test session runs no statement inside a transaction",
            ));
        }
        Err(MysqlError::unknown(
            "text execution is not part of this test",
        ))
    }

    fn affected_rows(&self) -> u64 {
        self.affected_rows
    }
}

impl TransactionSession {
    /// One DML, answered with an OK packet the way MySQL answers a text-protocol
    /// write. It exists so the status word that OK packet carries can be pinned
    /// while a transaction this session really owns is open.
    fn execute_write(&mut self, sql: &str) -> Result<Option<WriteOutcome>, MysqlError> {
        if !sql.to_ascii_uppercase().starts_with("INSERT") {
            return Ok(None);
        }
        Ok(Some(WriteOutcome {
            affected_rows: 1,
            last_insert_id: 0,
        }))
    }

    fn control_transaction(&mut self, sql: &str) -> Result<Option<bool>, MysqlError> {
        match classify_transaction_control(sql) {
            None => Ok(None),
            Some(TransactionControl::Begin { .. }) => {
                self.transaction_open = true;
                Ok(Some(true))
            }
            Some(TransactionControl::Commit | TransactionControl::Rollback) => {
                self.transaction_open = false;
                Ok(Some(false))
            }
            // This test session drives only BEGIN/COMMIT/ROLLBACK.
            Some(
                TransactionControl::Savepoint(_)
                | TransactionControl::RollbackToSavepoint(_)
                | TransactionControl::ReleaseSavepoint(_),
            ) => Err(MysqlError::unknown(
                "savepoints are not part of this test",
            )),
            Some(TransactionControl::Unsupported(feature)) => Err(MysqlError::unknown(format!(
                "{feature} is not supported by the read-only Rust SQL node"
            ))),
        }
    }

}

struct TransactionFactory;

impl QuerySessionFactory for TransactionFactory {
    type Session = TransactionSession;

    fn open_session(&self, _context: SessionContext) -> Result<Self::Session, MysqlError> {
        Ok(TransactionSession::default())
    }
}

/// Reads one OK packet and returns its `status_flags`. The OK payload is
/// `header(1) | affected_rows(lenenc) | last_insert_id(lenenc) | status_flags(2)
/// | warnings(2)`; both length-encoded ints are zero here, so the flags sit at
/// bytes 3..5. See `encode_ok_like_packet` in tidb-protocol.
fn read_ok_status_flags(reader: &mut PacketReader<TcpStream>) -> u16 {
    let ok = reader.read_packet().unwrap();
    assert_eq!(ok[0], 0, "expected an OK packet, got {ok:02x?}");
    assert_eq!(&ok[1..3], &[0, 0], "affected_rows and last_insert_id are 0");
    u16::from_le_bytes([ok[3], ok[4]])
}

/// Reads one OK packet answering a write and returns its `status_flags`. The
/// payload is `header(1) | affected_rows(lenenc) | last_insert_id(lenenc) |
/// status_flags(2) | warnings(2)`; both counts below 251 encode as one byte.
fn read_write_ok_status_flags(reader: &mut PacketReader<TcpStream>, affected_rows: u8) -> u16 {
    let ok = reader.read_packet().unwrap();
    assert_eq!(ok[0], 0, "expected an OK packet, got {ok:02x?}");
    assert_eq!(ok[1], affected_rows, "affected_rows");
    assert_eq!(ok[2], 0, "last_insert_id");
    u16::from_le_bytes([ok[3], ok[4]])
}

/// The regression for the data loss: a DML inside `BEGIN` must report the OPEN
/// transaction on its own OK packet.
///
/// Go reads `cc.ctx.Status()` per statement (`pkg/server/conn.go`) and passes it
/// to `writeOkWith`, so the INSERT's OK carries 0x0003. Reporting 0x0002 there
/// tells Connector/J with `useLocalTransactionState=true` that no transaction is
/// open; it then skips the COMMIT and the writes are silently dropped. This
/// pins the whole word for BEGIN -> DML -> COMMIT.
#[test]
fn a_write_inside_a_transaction_reports_the_open_transaction_on_its_own_ok_packet() {
    const SERVER_STATUS_IN_TRANS: u16 = 0x0001;
    const SERVER_STATUS_AUTOCOMMIT: u16 = 0x0002;

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let tracker = Arc::new(ConnectionTracker::default());
    let worker_tracker = Arc::clone(&tracker);
    let worker = std::thread::spawn(move || {
        let (stream, peer_addr) = listener.accept().unwrap();
        serve_mysql_connection(
            stream,
            peer_addr,
            ConnectionCancellation::default(),
            &TransactionFactory,
            &users(),
            &worker_tracker,
            DEFAULT_MAX_ALLOWED_PACKET,
        )
        .unwrap()
    });

    let mut client = TcpStream::connect(address).unwrap();
    let mut reader = PacketReader::new(client.try_clone().unwrap());
    authenticate(&mut client, &mut reader, "alice", b"secret");
    reader.set_sequence(2);
    // The post-authentication OK is written the same way, off the same live
    // status: a fresh session is in autocommit and in no transaction.
    assert_eq!(read_ok_status_flags(&mut reader), SERVER_STATUS_AUTOCOMMIT);

    let query = |sql: &str| {
        let mut command = vec![ComQuery];
        command.extend_from_slice(sql.as_bytes());
        command
    };

    // A write OUTSIDE any transaction: autocommit only.
    write_packet(&mut client, 0, &query("INSERT INTO t VALUES (1)"));
    reader.set_sequence(1);
    assert_eq!(
        read_write_ok_status_flags(&mut reader, 1),
        SERVER_STATUS_AUTOCOMMIT
    );

    write_packet(&mut client, 0, &query("BEGIN"));
    reader.set_sequence(1);
    assert_eq!(
        read_ok_status_flags(&mut reader),
        SERVER_STATUS_AUTOCOMMIT | SERVER_STATUS_IN_TRANS
    );

    // The statement the bug was about.
    write_packet(&mut client, 0, &query("INSERT INTO t VALUES (2)"));
    reader.set_sequence(1);
    assert_eq!(
        read_write_ok_status_flags(&mut reader, 1),
        SERVER_STATUS_AUTOCOMMIT | SERVER_STATUS_IN_TRANS,
        "the DML's OK packet must report the transaction Connector/J has to COMMIT"
    );

    // ComPing answers off the same live status rather than a constant, so the
    // client cannot be told mid-transaction that no transaction is open. Go's
    // `writeOK` also repeats the last statement's affected rows (the INSERT's
    // one row), as Go master over unistore does.
    write_packet(&mut client, 0, &[ComPing]);
    reader.set_sequence(1);
    assert_eq!(
        read_write_ok_status_flags(&mut reader, 1),
        SERVER_STATUS_AUTOCOMMIT | SERVER_STATUS_IN_TRANS
    );

    write_packet(&mut client, 0, &query("COMMIT"));
    reader.set_sequence(1);
    assert_eq!(read_ok_status_flags(&mut reader), SERVER_STATUS_AUTOCOMMIT);

    write_packet(&mut client, 0, &[ComQuit]);
    let report = worker.join().unwrap();
    assert_eq!(report.exit, ConnectionExit::Quit);
    assert_eq!(tracker.failed(), 0);
}

#[test]
fn begin_and_commit_dispatch_toggles_the_in_transaction_status_flag() {
    // pkg/session/tidb.go finishStmt / autocommit dispatch: BEGIN and COMMIT run
    // as transaction control, answering with an OK packet whose SERVER_STATUS_
    // IN_TRANS bit reflects whether a transaction is open — not as result sets.
    const SERVER_STATUS_IN_TRANS: u16 = 0x0001;
    const SERVER_STATUS_AUTOCOMMIT: u16 = 0x0002;

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let tracker = Arc::new(ConnectionTracker::default());
    let worker_tracker = Arc::clone(&tracker);
    let worker = std::thread::spawn(move || {
        let (stream, peer_addr) = listener.accept().unwrap();
        serve_mysql_connection(
            stream,
            peer_addr,
            ConnectionCancellation::default(),
            &TransactionFactory,
            &users(),
            &worker_tracker,
            DEFAULT_MAX_ALLOWED_PACKET,
        )
        .unwrap()
    });

    let mut client = TcpStream::connect(address).unwrap();
    let mut reader = PacketReader::new(client.try_clone().unwrap());
    authenticate(&mut client, &mut reader, "alice", b"secret");
    reader.set_sequence(2);
    assert_eq!(reader.read_packet().unwrap()[0], 0);

    let query = |sql: &str| {
        let mut command = vec![ComQuery];
        command.extend_from_slice(sql.as_bytes());
        command
    };

    // BEGIN opens the transaction: the OK packet advertises IN_TRANS.
    write_packet(&mut client, 0, &query("BEGIN"));
    reader.set_sequence(1);
    let flags = read_ok_status_flags(&mut reader);
    assert_eq!(
        flags,
        SERVER_STATUS_AUTOCOMMIT | SERVER_STATUS_IN_TRANS,
        "BEGIN must report an open transaction"
    );

    // A text query while the transaction is open fails closed rather than
    // silently running outside the pinned snapshot: the state change is real.
    write_packet(&mut client, 0, &query("SELECT 1"));
    reader.set_sequence(1);
    assert_eq!(
        reader.read_packet().unwrap()[0],
        0xff,
        "text ComQuery inside a transaction is fail-closed, not a fake no-op"
    );

    // COMMIT ends the transaction: IN_TRANS clears, autocommit remains.
    write_packet(&mut client, 0, &query("COMMIT"));
    reader.set_sequence(1);
    let flags = read_ok_status_flags(&mut reader);
    assert_eq!(
        flags, SERVER_STATUS_AUTOCOMMIT,
        "COMMIT must report the transaction closed"
    );

    // A fresh BEGIN re-opens IN_TRANS, proving end() truly reset the state, and
    // ROLLBACK ends the transaction identically to COMMIT for a read-only txn.
    write_packet(&mut client, 0, &query("BEGIN"));
    reader.set_sequence(1);
    assert_eq!(
        read_ok_status_flags(&mut reader),
        SERVER_STATUS_AUTOCOMMIT | SERVER_STATUS_IN_TRANS
    );
    write_packet(&mut client, 0, &query("ROLLBACK"));
    reader.set_sequence(1);
    assert_eq!(read_ok_status_flags(&mut reader), SERVER_STATUS_AUTOCOMMIT);

    write_packet(&mut client, 0, &[ComQuit]);
    let report = worker.join().unwrap();
    assert_eq!(report.exit, ConnectionExit::Quit);
    // The four transaction-control statements each count as a query; the failed
    // in-transaction SELECT does not.
    assert_eq!(report.queries, 4);
    assert_eq!(tracker.active(), 0);
    assert_eq!(tracker.completed(), 1);
    assert_eq!(tracker.failed(), 0);
}

// ---------------------------------------------------------------------------
// ComStmtSendLongData (0x18): the silent command with a buffer.
// ---------------------------------------------------------------------------

/// One bound parameter as the long-data tests compare it: a string or blob
/// parameter's bytes, wherever they came from.
#[derive(Clone, Debug, PartialEq, Eq)]
enum BoundValue {
    Int(i64),
    Bytes(Vec<u8>),
    Null,
}

impl BoundValue {
    fn of(value: &tidb_param::PreparedValue) -> Self {
        match value {
            tidb_param::PreparedValue::SignedLongLong(value) => Self::Int(*value),
            tidb_param::PreparedValue::String(bytes)
            | tidb_param::PreparedValue::Bytes(bytes) => Self::Bytes(bytes.clone()),
            tidb_param::PreparedValue::Null => Self::Null,
            other => panic!("unexpected long-data test parameter {other:?}"),
        }
    }
}

/// Records the exact bind values every prepared write receives, which is where
/// a long-data parameter must arrive as one concatenated byte string.
struct LongDataSession {
    bound: Arc<Mutex<Vec<Vec<BoundValue>>>>,
    long_data_quota: Option<i64>,
    long_data_consumed: Option<Arc<Mutex<i64>>>,
    max_allowed_packet: Option<Arc<std::sync::atomic::AtomicUsize>>,
}

impl QuerySession for LongDataSession {
    fn affected_rows(&self) -> u64 {
        1
    }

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
        Err(MysqlError::unknown(
            "text execution is not part of this test",
        ))
    }

    fn prepare_general(&mut self, sql: &str) -> Result<PreparedGeneral, MysqlError> {
        Ok(PreparedGeneral::new(sql.to_owned(), sql.matches('?').count(), Vec::new()))
    }

    fn execute_general<'a>(
        &'a mut self,
        _statement: &PreparedGeneral,
        values: &[tidb_param::PreparedValue],
    ) -> Result<GeneralExecuteOutcome<'a>, MysqlError> {
        self.bound
            .lock()
            .unwrap()
            .push(values.iter().map(BoundValue::of).collect());
        Ok(GeneralExecuteOutcome::Write(WriteOutcome {
            affected_rows: 1,
            last_insert_id: 0,
        }))
    }

    fn try_consume_long_data(&mut self, bytes: i64) -> bool {
        let (Some(quota), Some(consumed)) = (&self.long_data_quota, &self.long_data_consumed)
        else {
            return true;
        };
        let mut consumed = consumed.lock().unwrap();
        if *quota > 0 && consumed.saturating_add(bytes) >= *quota {
            return false;
        }
        *consumed += bytes;
        true
    }

    fn release_long_data(&mut self, bytes: i64) {
        if let Some(consumed) = &self.long_data_consumed {
            *consumed.lock().unwrap() -= bytes;
        }
    }

    fn max_allowed_packet(&self) -> Option<usize> {
        self.max_allowed_packet.as_ref().map(|limit| limit.load(std::sync::atomic::Ordering::SeqCst))
    }

    fn connection_id(&self) -> u64 {
        42
    }
}

struct LongDataFactory {
    bound: Arc<Mutex<Vec<Vec<BoundValue>>>>,
    long_data_quota: Option<i64>,
    long_data_consumed: Option<Arc<Mutex<i64>>>,
    max_allowed_packet: Option<Arc<std::sync::atomic::AtomicUsize>>,
}

impl QuerySessionFactory for LongDataFactory {
    type Session = LongDataSession;

    fn open_session(&self, _context: SessionContext) -> Result<Self::Session, MysqlError> {
        Ok(LongDataSession {
            bound: Arc::clone(&self.bound),
            long_data_quota: self.long_data_quota,
            long_data_consumed: self.long_data_consumed.as_ref().map(Arc::clone),
            max_allowed_packet: self.max_allowed_packet.clone(),
        })
    }
}

fn send_long_data_command(statement_id: u32, parameter_id: u16, chunk: &[u8]) -> Vec<u8> {
    let mut command = vec![ComStmtSendLongData];
    command.extend_from_slice(&statement_id.to_le_bytes());
    command.extend_from_slice(&parameter_id.to_le_bytes());
    command.extend_from_slice(chunk);
    command
}

/// Prepares the two-marker INSERT and consumes its three response packets.
fn prepare_long_data_insert(client: &mut TcpStream, reader: &mut PacketReader<TcpStream>) -> u32 {
    let mut command = vec![ComStmtPrepare];
    command.extend_from_slice(b"INSERT INTO campaign187.notes (id, note) VALUES (?, ?)");
    write_packet(client, 0, &command);
    reader.set_sequence(1);
    let prepare_ok = reader.read_packet().unwrap();
    assert_eq!(prepare_ok[0], 0);
    assert_eq!(u16::from_le_bytes([prepare_ok[7], prepare_ok[8]]), 2);
    assert_ne!(reader.read_packet().unwrap()[0], 0xff);
    assert_ne!(reader.read_packet().unwrap()[0], 0xff);
    u32::from_le_bytes(prepare_ok[1..5].try_into().unwrap())
}

/// Asserts the server has nothing further to say, which is how a command that
/// must answer with silence is observed: not by parsing its reply, but by
/// counting that no reply exists.
fn assert_no_pending_packet(
    socket: &TcpStream,
    reader: &mut PacketReader<TcpStream>,
    context: &str,
) {
    socket
        .set_read_timeout(Some(std::time::Duration::from_millis(250)))
        .unwrap();
    let pending = reader.read_packet();
    socket.set_read_timeout(None).unwrap();
    assert!(
        pending.is_err(),
        "{context}: the server wrote an unexpected packet {:?}",
        pending.map(|packet| packet.first().copied())
    );
}

#[test]
fn send_long_data_writes_no_packet_and_lands_as_the_concatenated_parameter() {
    // pkg/server/conn_stmt.go:610-625 handleStmtSendLongData returns nil,
    // and pkg/server/conn.go:1578-1579 dispatches it: a nil return writes no
    // packet at all. Answering with an ERR desynchronises the stream, and
    // answering with silence alone would drop the data, so this test pins
    // both halves at once -- zero response packets AND the concatenated value.
    // pkg/server/driver_tidb.go:104-116 TiDBStatement.AppendParam appends.
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let bound = Arc::new(Mutex::new(Vec::new()));
    let tracker = Arc::new(ConnectionTracker::default());
    let worker_bound = Arc::clone(&bound);
    let worker_tracker = Arc::clone(&tracker);
    let worker = std::thread::spawn(move || {
        let (stream, peer_addr) = listener.accept().unwrap();
        let factory = LongDataFactory {
            bound: worker_bound,
            long_data_quota: None,
            long_data_consumed: None,
            max_allowed_packet: None,
        };
        serve_mysql_connection(
            stream,
            peer_addr,
            ConnectionCancellation::default(),
            &factory,
            &users(),
            &worker_tracker,
            DEFAULT_MAX_ALLOWED_PACKET,
        )
        .unwrap()
    });

    let mut client = TcpStream::connect(address).unwrap();
    let read_side = client.try_clone().unwrap();
    let timeout_side = client.try_clone().unwrap();
    let mut reader = PacketReader::new(read_side);
    authenticate(&mut client, &mut reader, "alice", b"secret");
    reader.set_sequence(2);
    assert_eq!(reader.read_packet().unwrap()[0], 0);

    let statement_id = prepare_long_data_insert(&mut client, &mut reader);

    // Two chunks for parameter 1, exactly as a JDBC `setBlob` past
    // `blobSendChunkSize` or a C-API `mysql_stmt_send_long_data` loop sends
    // them. The client does not read between them.
    write_packet(
        &mut client,
        0,
        &send_long_data_command(statement_id, 1, b"the first half, "),
    );
    write_packet(
        &mut client,
        0,
        &send_long_data_command(statement_id, 1, b"then the second"),
    );
    // Nothing may be on the wire yet: not after the first chunk, not after
    // the second. This is the packet count, taken before the execute reply
    // can be mistaken for it.
    assert_no_pending_packet(&timeout_side, &mut reader, "after two long-data chunks");

    // The execute carries the OTHER parameter only: the long-data parameter
    // occupies no bytes in the value section at all.
    let mut execute = vec![ComStmtExecute];
    execute.extend_from_slice(&statement_id.to_le_bytes());
    execute.push(0);
    execute.extend_from_slice(&1_u32.to_le_bytes());
    execute.push(0); // null bitmap: neither parameter is NULL
    execute.push(1); // new parameter types bound
    execute.extend_from_slice(&[TYPE_LONGLONG, 0, TYPE_BLOB, 0]);
    execute.extend_from_slice(&7_i64.to_le_bytes());
    write_packet(&mut client, 0, &execute);

    reader.set_sequence(1);
    let ok = reader.read_packet().unwrap();
    assert_eq!(
        ok[0],
        0,
        "the execute is answered by an OK packet, and it is the FIRST packet \
         written since the prepare response; server said: {}",
        String::from_utf8_lossy(&ok)
    );
    assert_eq!(ok[1], 1, "exactly one row was affected");
    assert_no_pending_packet(&timeout_side, &mut reader, "after the execute reply");

    assert_eq!(
        *bound.lock().unwrap(),
        vec![vec![
            BoundValue::Int(7),
            BoundValue::Bytes(b"the first half, then the second".to_vec()),
        ]],
        "the two chunks land as one concatenated value, in chunk order"
    );

    write_packet(&mut client, 0, &[ComQuit]);
    let report = worker.join().unwrap();
    assert_eq!(report.exit, ConnectionExit::Quit);
    assert_eq!(
        report.commands.stmt_send_long_data_commands, 2,
        "both long-data commands were dispatched -- the silence is a handled \
         command, not an ignored one"
    );
    assert_eq!(report.commands.stmt_execute_successes, 1);
}

#[test]
fn long_data_quota_refuses_before_copy_and_releases_on_execute_and_close() {
    // pkg/server/driver_tidb.go:126-132 charges SEND_LONG_DATA to the
    // session tracker, refuses a chunk that reaches tidb_mem_quota_query, and
    // reports the sticky refusal only on EXECUTE. The bytes accepted before
    // that refusal are released by the unconditional RESET in EXECUTE; a
    // later accepted buffer is released by CLOSE.
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let bound = Arc::new(Mutex::new(Vec::new()));
    let consumed = Arc::new(Mutex::new(0_i64));
    let tracker = Arc::new(ConnectionTracker::default());
    let worker_bound = Arc::clone(&bound);
    let worker_consumed = Arc::clone(&consumed);
    let worker_tracker = Arc::clone(&tracker);
    let worker = std::thread::spawn(move || {
        let (stream, peer_addr) = listener.accept().unwrap();
        let factory = LongDataFactory {
            bound: worker_bound,
            long_data_quota: Some(1024),
            long_data_consumed: Some(worker_consumed),
            max_allowed_packet: None,
        };
        serve_mysql_connection(
            stream,
            peer_addr,
            ConnectionCancellation::default(),
            &factory,
            &users(),
            &worker_tracker,
            DEFAULT_MAX_ALLOWED_PACKET,
        )
        .unwrap()
    });

    let mut client = TcpStream::connect(address).unwrap();
    let read_side = client.try_clone().unwrap();
    let timeout_side = client.try_clone().unwrap();
    let mut reader = PacketReader::new(read_side);
    authenticate(&mut client, &mut reader, "alice", b"secret");
    reader.set_sequence(2);
    assert_eq!(reader.read_packet().unwrap()[0], 0);

    let statement_id = prepare_long_data_insert(&mut client, &mut reader);
    write_packet(
        &mut client,
        0,
        &send_long_data_command(statement_id, 1, &vec![b'a'; 600]),
    );
    write_packet(
        &mut client,
        0,
        &send_long_data_command(statement_id, 1, &vec![b'b'; 500]),
    );
    assert_no_pending_packet(&timeout_side, &mut reader, "after the refused quota chunk");
    assert_eq!(*consumed.lock().unwrap(), 600);

    // EXECUTE has no long-data bytes in its value section. The sticky quota
    // verdict is returned before the configured write path is entered.
    let mut execute = vec![ComStmtExecute];
    execute.extend_from_slice(&statement_id.to_le_bytes());
    execute.push(0);
    execute.extend_from_slice(&1_u32.to_le_bytes());
    execute.push(0);
    execute.push(1);
    execute.extend_from_slice(&[TYPE_LONGLONG, 0, TYPE_BLOB, 0]);
    execute.extend_from_slice(&7_i64.to_le_bytes());
    write_packet(&mut client, 0, &execute);
    reader.set_sequence(1);
    let error = reader.read_packet().unwrap();
    assert_eq!(error[0], 0xff, "EXECUTE must return an ERR packet");
    assert_eq!(u16::from_le_bytes([error[1], error[2]]), 8175);
    assert_eq!(&error[4..9], b"HY000");
    assert_eq!(
        *consumed.lock().unwrap(),
        0,
        "EXECUTE reset releases prior bytes"
    );
    assert!(
        bound.lock().unwrap().is_empty(),
        "quota failure skips the write"
    );

    // A later chunk is accepted again after RESET released the old bytes.
    write_packet(
        &mut client,
        0,
        &send_long_data_command(statement_id, 1, &vec![b'c'; 1023]),
    );
    assert_no_pending_packet(&timeout_side, &mut reader, "after a post-reset chunk");
    assert_eq!(*consumed.lock().unwrap(), 1023);
    let mut close = vec![ComStmtClose];
    close.extend_from_slice(&statement_id.to_le_bytes());
    write_packet(&mut client, 0, &close);
    write_packet(&mut client, 0, &[ComQuit]);
    let report = worker.join().unwrap();
    assert_eq!(
        *consumed.lock().unwrap(),
        0,
        "CLOSE releases long-data bytes still held by the statement"
    );
    assert_eq!(report.exit, ConnectionExit::Quit);
    assert_eq!(report.commands.stmt_send_long_data_commands, 3);
    assert_eq!(report.commands.stmt_execute_successes, 0);
}

#[test]
fn stmt_reset_drops_the_long_data_buffer_before_the_next_execute() {
    // pkg/server/conn_stmt.go:627-631 names what RESET must clear: the open
    // cursor and "the argument sent through SEND_LONG_DATA".
    // pkg/server/driver_tidb.go:151-160 stmt.Reset nils every boundParams[i].
    // This is also the no-long-data control: its value arrives entirely in
    // the execute payload.
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let bound = Arc::new(Mutex::new(Vec::new()));
    let tracker = Arc::new(ConnectionTracker::default());
    let worker_bound = Arc::clone(&bound);
    let worker_tracker = Arc::clone(&tracker);
    let worker = std::thread::spawn(move || {
        let (stream, peer_addr) = listener.accept().unwrap();
        let factory = LongDataFactory {
            bound: worker_bound,
            long_data_quota: None,
            long_data_consumed: None,
            max_allowed_packet: None,
        };
        serve_mysql_connection(
            stream,
            peer_addr,
            ConnectionCancellation::default(),
            &factory,
            &users(),
            &worker_tracker,
            DEFAULT_MAX_ALLOWED_PACKET,
        )
        .unwrap()
    });

    let mut client = TcpStream::connect(address).unwrap();
    let read_side = client.try_clone().unwrap();
    let timeout_side = client.try_clone().unwrap();
    let mut reader = PacketReader::new(read_side);
    authenticate(&mut client, &mut reader, "alice", b"secret");
    reader.set_sequence(2);
    assert_eq!(reader.read_packet().unwrap()[0], 0);

    let statement_id = prepare_long_data_insert(&mut client, &mut reader);

    write_packet(
        &mut client,
        0,
        &send_long_data_command(statement_id, 1, b"abandoned"),
    );
    assert_no_pending_packet(&timeout_side, &mut reader, "after the long-data chunk");

    // ComStmtReset, unlike SEND_LONG_DATA, DOES answer: Go's
    // handleStmtReset ends in `cc.writeOK` on every path.
    let mut reset = vec![ComStmtReset];
    reset.extend_from_slice(&statement_id.to_le_bytes());
    write_packet(&mut client, 0, &reset);
    reader.set_sequence(1);
    assert_eq!(reader.read_packet().unwrap()[0], 0, "RESET answers with OK");

    // Both parameters now arrive in the payload, the abandoned chunk having
    // been dropped. If the buffer survived the reset, parameter 1 would be
    // "abandoned" instead.
    let mut execute = vec![ComStmtExecute];
    execute.extend_from_slice(&statement_id.to_le_bytes());
    execute.push(0);
    execute.extend_from_slice(&1_u32.to_le_bytes());
    execute.push(0);
    execute.push(1);
    execute.extend_from_slice(&[TYPE_LONGLONG, 0, TYPE_BLOB, 0]);
    execute.extend_from_slice(&9_i64.to_le_bytes());
    execute.push(4);
    execute.extend_from_slice(b"kept");
    write_packet(&mut client, 0, &execute);
    reader.set_sequence(1);
    let ok = reader.read_packet().unwrap();
    assert_eq!(ok[0], 0, "the execute after a reset succeeds");

    assert_eq!(
        *bound.lock().unwrap(),
        vec![vec![
            BoundValue::Int(9),
            BoundValue::Bytes(b"kept".to_vec()),
        ]],
        "the reset dropped the long-data buffer; the payload value is used"
    );

    write_packet(&mut client, 0, &[ComQuit]);
    let report = worker.join().unwrap();
    assert_eq!(report.exit, ConnectionExit::Quit);
    assert_eq!(report.commands.stmt_reset_commands, 1);
}

/// Go `ReplaceExec.setMessage` / `InsertExec.setMessage`
/// (`pkg/executor/replace.go:211`, `insert.go:557`): a multi-row INSERT or
/// REPLACE composes `Records: N  Duplicates: W  Warnings: M` into the
/// statement context, and Go's `writeOKWith` appends that text to the OK
/// packet (`pkg/server/conn.go`). The connection writer must forward the
/// session's composed message as the OK packet's info field.
#[test]
fn a_multi_row_write_ok_packet_carries_the_records_message_as_info() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let worker = std::thread::spawn(move || {
        let (stream, peer_addr) = listener.accept().unwrap();
        serve_mysql_connection(
            stream,
            peer_addr,
            ConnectionCancellation::default(),
            &MessageFactory,
            &users(),
            &Arc::new(ConnectionTracker::default()),
            DEFAULT_MAX_ALLOWED_PACKET,
        )
        .unwrap()
    });

    let mut client = TcpStream::connect(address).unwrap();
    let read_side = client.try_clone().unwrap();
    let mut reader = PacketReader::new(read_side);
    authenticate(&mut client, &mut reader, "alice", b"secret");
    reader.set_sequence(2);
    assert_eq!(reader.read_packet().unwrap()[0], 0);

    write_packet(
        &mut client,
        0,
        &[&[ComQuery][..], b"REPLACE INTO m.rows VALUES (1), (2)"].concat(),
    );
    reader.set_sequence(1);
    let ok = reader.read_packet().unwrap();
    assert_eq!(ok[0], 0, "a write answers with OK");
    // The info text rides the OK packet tail as a length-encoded string:
    // exactly Go's ErrInsertInfo text for the counts the session composed.
    // Header ahead of it: affected-rows varint, insert-id varint, and the
    // two-byte warning count.
    let text = b"Records: 2  Duplicates: 1  Warnings: 0";
    let tail = &ok[ok.len() - text.len() - 1..];
    assert_eq!(tail[0], text.len() as u8, "length-encoded info string");
    assert_eq!(
        &tail[1..],
        &text[..],
        "the OK packet carries Go's ErrInsertInfo info text"
    );

    write_packet(&mut client, 0, &[ComQuit]);
    worker.join().unwrap();
}

struct MessageFactory;

impl QuerySessionFactory for MessageFactory {
    type Session = MessageSession;

    fn open_session(&self, _context: SessionContext) -> Result<Self::Session, MysqlError> {
        Ok(MessageSession)
    }
}

/// A session whose multi-row REPLACE composed Go's message, the way the real
/// configured-write sessions do after `compose_insert_ok_message`.
struct MessageSession;

impl QuerySession for MessageSession {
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
        if !sql.to_ascii_uppercase().starts_with("REPLACE") {
            return Err(MysqlError::unknown(
                "only the REPLACE is part of this test",
            ));
        }
        Ok(None)
    }

    fn affected_rows(&self) -> u64 {
        3
    }

    fn warning_count(&self) -> u16 {
        0
    }

    fn statement_info(&self) -> Vec<u8> {
        b"Records: 2  Duplicates: 1  Warnings: 0".to_vec()
    }
}

/// A session whose last statement left Go's `AffectedRows`, `LastInsertID`
/// and `LastMessage` (a three-row INSERT).
struct LastStatementSession;

impl QuerySession for LastStatementSession {
    fn parse_statement(&mut self, sql: &str) -> Result<tidb_ast::Stmt, MysqlError> {
        tidb_parser::parse(sql).map_err(|error| MysqlError::unknown(format!("{error:?}")))
    }

    fn execute_stmt<'a>(
        &'a mut self,
        _sql: &str,
        _stmt: &tidb_ast::Stmt,
    ) -> Result<Option<QueryResult<'a>>, MysqlError> {
        Ok(None)
    }

    fn affected_rows(&self) -> u64 {
        3
    }

    fn last_insert_id(&self) -> u64 {
        1
    }

    fn statement_info(&self) -> Vec<u8> {
        b"Records: 3  Duplicates: 0  Warnings: 0".to_vec()
    }

    /// A text without a statement holds none (Go `handleQuery`'s
    /// `len(stmts) == 0`).
    fn parse<'a>(&mut self, sql: &'a str) -> Result<Vec<(Cow<'a, str>, tidb_ast::Stmt)>, MysqlError> {
        parse_multi(sql)
    }
}

/// Go `session.Parse`: the statements of a text, each with its own text.
fn parse_multi<'a>(sql: &str) -> Result<Vec<(Cow<'a, str>, tidb_ast::Stmt)>, MysqlError> {
    let statements = tidb_parser::parse_multi(sql).map_err(|error| MysqlError::unknown(format!("{error:?}")))?;
    Ok(statements
        .into_iter()
        .map(|stmt| (Cow::Owned(String::from_utf8_lossy(stmt.original_text()).into_owned()), stmt))
        .collect())
}

struct LastStatementFactory;

impl QuerySessionFactory for LastStatementFactory {
    type Session = LastStatementSession;

    fn open_session(&self, _context: SessionContext) -> Result<Self::Session, MysqlError> {
        Ok(LastStatementSession)
    }
}

/// Go `writeOK` (`writeOkWith`) reads the session's last affected rows,
/// insert id and message: a query that parses to no statement, and a
/// `ComPing`, answer what the previous statement left. Go master over
/// unistore: after a three-row INSERT, `/* only a comment */` answers 3
/// rows, insert id 1, `Records: 3  Duplicates: 0  Warnings: 0`.
#[test]
fn a_bare_ok_reports_the_last_statements_rows_id_and_message() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let tracker = Arc::new(ConnectionTracker::default());
    let worker_tracker = Arc::clone(&tracker);
    let worker = std::thread::spawn(move || {
        let (stream, peer_addr) = listener.accept().unwrap();
        serve_mysql_connection(
            stream,
            peer_addr,
            ConnectionCancellation::default(),
            &LastStatementFactory,
            &users(),
            &worker_tracker,
            DEFAULT_MAX_ALLOWED_PACKET,
        )
        .unwrap()
    });

    let mut client = TcpStream::connect(address).unwrap();
    let read_side = client.try_clone().unwrap();
    let mut reader = PacketReader::new(read_side);
    authenticate(&mut client, &mut reader, "alice", b"secret");
    reader.set_sequence(2);
    assert_eq!(reader.read_packet().unwrap()[0], 0);

    let info = b"Records: 3  Duplicates: 0  Warnings: 0";
    let expect_ok = |packet: Vec<u8>| {
        assert_eq!(&packet[..3], &[0x00, 3, 1], "{packet:?}");
        // status (2) and warnings (2), then the length-encoded message.
        assert_eq!(packet[7] as usize, info.len(), "{packet:?}");
        assert_eq!(&packet[8..], info, "{packet:?}");
    };
    let mut query = vec![ComQuery];
    query.extend_from_slice(b"/* only a comment */");
    write_packet(&mut client, 0, &query);
    reader.set_sequence(1);
    expect_ok(reader.read_packet().unwrap());

    write_packet(&mut client, 0, &[ComPing]);
    reader.set_sequence(1);
    expect_ok(reader.read_packet().unwrap());

    write_packet(&mut client, 0, &[ComQuit]);
    drop(client);
    assert_eq!(worker.join().unwrap().exit, ConnectionExit::Quit);
}

/// Go `TestStmtSendLongDataMaxAllowedPacket` (`pkg/server/conn_stmt_test.go`)
/// over the wire: `AppendParam` bounds a parameter by the session's
/// `max_allowed_packet` (`vars.MaxAllowedPacket`), stops appending once a
/// chunk would pass it, and the following EXECUTE answers
/// `ErrNetPacketTooLarge` with the buffers reset. The chunks stay under the
/// limit because the packet reader enforces it too.
#[test]
fn test_stmt_send_long_data_max_allowed_packet() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let bound = Arc::new(Mutex::new(Vec::new()));
    let limit = Arc::new(std::sync::atomic::AtomicUsize::new(1024));
    let worker_limit = Arc::clone(&limit);
    let tracker = Arc::new(ConnectionTracker::default());
    let worker_bound = Arc::clone(&bound);
    let worker_tracker = Arc::clone(&tracker);
    let worker = std::thread::spawn(move || {
        let (stream, peer_addr) = listener.accept().unwrap();
        let factory = LongDataFactory {
            bound: worker_bound,
            long_data_quota: None,
            long_data_consumed: None,
            max_allowed_packet: Some(worker_limit),
        };
        serve_mysql_connection(
            stream,
            peer_addr,
            ConnectionCancellation::default(),
            &factory,
            &users(),
            &worker_tracker,
            DEFAULT_MAX_ALLOWED_PACKET,
        )
        .unwrap()
    });

    let mut client = TcpStream::connect(address).unwrap();
    let read_side = client.try_clone().unwrap();
    let timeout_side = client.try_clone().unwrap();
    let mut reader = PacketReader::new(read_side);
    authenticate(&mut client, &mut reader, "alice", b"secret");
    reader.set_sequence(2);
    assert_eq!(reader.read_packet().unwrap()[0], 0);

    let statement_id = prepare_long_data_insert(&mut client, &mut reader);
    for chunk in [vec![b'a'; 600], vec![b'a'; 424]] {
        write_packet(&mut client, 0, &send_long_data_command(statement_id, 1, &chunk));
    }
    // 1024 bytes are within the limit; one more byte passes it.
    write_packet(&mut client, 0, &send_long_data_command(statement_id, 1, b"c"));
    assert_no_pending_packet(&timeout_side, &mut reader, "after the oversized chunk");

    let mut execute = vec![ComStmtExecute];
    execute.extend_from_slice(&statement_id.to_le_bytes());
    execute.push(0);
    execute.extend_from_slice(&1_u32.to_le_bytes());
    execute.push(0);
    execute.push(1);
    execute.extend_from_slice(&[TYPE_LONGLONG, 0, TYPE_BLOB, 0]);
    execute.extend_from_slice(&7_i64.to_le_bytes());
    write_packet(&mut client, 0, &execute);
    reader.set_sequence(1);
    let error = reader.read_packet().unwrap();
    assert_eq!(error[0], 0xff, "EXECUTE must return an ERR packet");
    assert_eq!(u16::from_le_bytes([error[1], error[2]]), 1153);
    assert!(bound.lock().unwrap().is_empty(), "the oversized parameter skips the write");

    // RESET by EXECUTE: a parameter within the limit binds again.
    write_packet(&mut client, 0, &send_long_data_command(statement_id, 1, &vec![b'd'; 1000]));
    write_packet(&mut client, 0, &execute);
    reader.set_sequence(1);
    assert_eq!(reader.read_packet().unwrap()[0], 0, "EXECUTE after RESET succeeds");
    assert_eq!(bound.lock().unwrap().len(), 1);

    // Go `CheckLongDataSize`: EXECUTE measures what is bound against the
    // limit in force now, which may be lower than when the data came.
    write_packet(&mut client, 0, &send_long_data_command(statement_id, 1, &vec![b'e'; 1000]));
    assert_no_pending_packet(&timeout_side, &mut reader, "after a chunk within the limit");
    limit.store(999, std::sync::atomic::Ordering::SeqCst);
    write_packet(&mut client, 0, &execute);
    reader.set_sequence(1);
    let error = reader.read_packet().unwrap();
    assert_eq!(error[0], 0xff, "EXECUTE must return an ERR packet");
    assert_eq!(u16::from_le_bytes([error[1], error[2]]), 1153);
    assert_eq!(bound.lock().unwrap().len(), 1, "the oversized parameter skips the write");
    write_packet(&mut client, 0, &[ComQuit]);
    worker.join().unwrap();
}

struct FailingBeforeBytesRows;

impl ResultSetSource for FailingBeforeBytesRows {
    fn new_chunk(&self) -> Chunk {
        Chunk::new(self.field_types(), 8, 8)
    }

    fn field_types(&self) -> &[tidb_datatype::FieldType] {
        bigint()
    }

    fn next_chunk(&mut self, chunk: &mut Chunk) -> Result<(), tidb_terror::MysqlError> {
        let _ = chunk;
        Err(tidb_terror::MysqlError::unknown("boom before first row"))
    }

    fn fields(&mut self) -> Result<Vec<ResultFieldMetadata>, tidb_terror::MysqlError> {
        Ok(vec![prepared_balance_column()])
    }

    fn finish(&mut self) -> Result<(), tidb_terror::MysqlError> {
        Ok(())
    }

    fn close(&mut self) -> Result<(), tidb_terror::MysqlError> {
        Ok(())
    }
}

struct MultiStatementStreamErrorSession;

impl QuerySession for MultiStatementStreamErrorSession {
    fn parse_statement(&mut self, sql: &str) -> Result<tidb_ast::Stmt, MysqlError> {
        Ok(tidb_parser::parse(sql)
            .unwrap_or_else(|_| tidb_parser::parse("SELECT 1").expect("a statement")))
    }

    fn parse<'a>(&mut self, sql: &'a str) -> Result<Vec<(Cow<'a, str>, tidb_ast::Stmt)>, MysqlError> {
        parse_multi(sql)
    }

    fn execute_stmt<'a>(
        &'a mut self,
        sql: &str,
        _stmt: &tidb_ast::Stmt,
    ) -> Result<Option<QueryResult<'a>>, MysqlError> {
        if sql.starts_with("SELECT") {
            Ok(Some(QueryResult::new(Box::new(FailingBeforeBytesRows))))
        } else {
            Ok(None)
        }
    }
}

struct MultiStatementStreamErrorFactory;

impl QuerySessionFactory for MultiStatementStreamErrorFactory {
    type Session = MultiStatementStreamErrorSession;

    fn open_session(&self, _context: SessionContext) -> Result<Self::Session, MysqlError> {
        Ok(MultiStatementStreamErrorSession)
    }
}

#[test]
fn multi_statement_result_set_error_preserves_packet_sequence() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let tracker = Arc::new(ConnectionTracker::default());
    let worker_tracker = Arc::clone(&tracker);
    let worker = std::thread::spawn(move || {
        let (stream, peer_addr) = listener.accept().unwrap();
        serve_mysql_connection(
            stream,
            peer_addr,
            ConnectionCancellation::default(),
            &MultiStatementStreamErrorFactory,
            &users(),
            &worker_tracker,
            DEFAULT_MAX_ALLOWED_PACKET,
        )
        .unwrap()
    });

    let mut client = TcpStream::connect(address).unwrap();
    let read_side = client.try_clone().unwrap();
    let mut reader = PacketReader::new(read_side);
    authenticate(&mut client, &mut reader, "alice", b"secret");
    reader.set_sequence(2);
    assert_eq!(reader.read_packet().unwrap()[0], 0);

    let mut query = vec![ComQuery];
    query.extend_from_slice(b"SET @a = 1; SET @b = 2; SELECT 1");
    write_packet(&mut client, 0, &query);
    reader.set_sequence(1);
    assert_eq!(reader.read_packet().unwrap()[0], 0x00, "statement 1 OK (seq 1)");
    assert_eq!(reader.read_packet().unwrap()[0], 0x00, "statement 2 OK (seq 2)");
    let err = reader.read_packet().unwrap();
    assert_eq!(err[0], 0xff, "statement 3 ERR must carry seq 3");
    assert_eq!(u16::from_le_bytes([err[1], err[2]]), 1105);

    write_packet(&mut client, 0, &[ComQuit]);
    drop(client);
    assert_eq!(worker.join().unwrap().exit, ConnectionExit::Quit);
}

struct EndingSession;

impl QuerySession for EndingSession {
    fn parse_statement(&mut self, sql: &str) -> Result<tidb_ast::Stmt, MysqlError> {
        Ok(tidb_parser::parse(sql).expect("a statement"))
    }

    fn execute_stmt<'a>(
        &'a mut self,
        _sql: &str,
        _stmt: &tidb_ast::Stmt,
    ) -> Result<Option<QueryResult<'a>>, MysqlError> {
        Ok(None)
    }

    fn wait_timeout(&self) -> std::time::Duration {
        std::time::Duration::from_secs(1)
    }
}

/// Refuses its sessions with `refusal`, if there is one.
struct EndingFactory {
    refusal: Option<MysqlError>,
}

impl QuerySessionFactory for EndingFactory {
    type Session = EndingSession;

    fn open_session(&self, _context: SessionContext) -> Result<Self::Session, MysqlError> {
        self.refusal.clone().map_or(Ok(EndingSession), Err)
    }
}

/// Go `clientConn.handleDispatchError`: the error any command returns is
/// answered by `writeError`, which knows only `*terror.Error`s, counted and
/// logged. The answers are a Go server's.
#[test]
fn a_refused_command_is_answered_counted_and_logged_as_in_go() {
    let sink = Arc::new(tidb_log::MemorySink::default());
    let config = tidb_log::Config { level: "info".into(), disable_timestamp: true, ..Default::default() };
    let (logger, _) = tidb_log::init_test_logger(sink.clone(), &config).unwrap();
    let _restore = tidb_log::replace_globals(logger);
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let worker = std::thread::spawn(move || {
        let (stream, peer_addr) = listener.accept().unwrap();
        serve_mysql_connection(
            stream,
            peer_addr,
            ConnectionCancellation::default(),
            &EndingFactory { refusal: None },
            &users(),
            &Arc::new(ConnectionTracker::default()),
            DEFAULT_MAX_ALLOWED_PACKET,
        )
        .unwrap();
    });
    let mut client = TcpStream::connect(address).unwrap();
    let mut reader = PacketReader::new(client.try_clone().unwrap());
    authenticate(&mut client, &mut reader, "alice", b"secret");
    reader.set_sequence(2);
    assert_eq!(reader.read_packet().unwrap()[0], 0);

    let counted = || tidb_metrics::server::EXECUTE_ERROR_TOTAL.with_label_values(&["unknown", "", "default"]).get();
    let unknown = |command| format!("ERROR 1243 (HY000): Unknown prepared statement handler 999 given to {command}");
    let handle = 999_u32.to_le_bytes();
    for (command, answer) in [
        ([&[0x17][..], &handle, &[0, 1, 0, 0, 0]].concat(), unknown("stmt_execute")),
        ([&[0x18][..], &handle, &[0, 0, 1]].concat(), unknown("stmt_send_longdata")),
        ([&[0x1a][..], &handle].concat(), unknown("stmt_reset")),
        ([&[0x1c][..], &handle, &[1, 0, 0, 0]].concat(), unknown("stmt_fetch")),
        (vec![29], "ERROR 1105 (HY000): command 29 not supported now".to_owned()),
    ] {
        let (before, start) = (counted(), sink.string().len());
        write_packet(&mut client, 0, &command);
        reader.set_sequence(1);
        let packet = reader.read_packet().unwrap();
        assert_mysql_error(&packet, 1105, b"HY000");
        assert_eq!(String::from_utf8_lossy(&packet[9..]), answer);
        // The connection answers PING once the command's end is done.
        write_packet(&mut client, 0, &[0x0e]);
        reader.set_sequence(1);
        assert_eq!(reader.read_packet().unwrap()[0], 0);
        assert_eq!(counted() - before, 1, "{answer}");
        let log = sink.string()[start..].to_owned();
        let line = log.lines().find(|line| line.contains("command dispatched failed")).unwrap_or_else(|| panic!("{answer}: {log}"));
        assert!(line.contains("[\"command dispatched failed\"] [conn="), "{line}");
        assert!(line.contains(&answer), "{line}");
    }
    write_packet(&mut client, 0, &[ComQuit]);
    worker.join().unwrap();
}

/// Go `Server.onConn`'s `handleHandshakeError` and `clientConn.Run`'s
/// `handleReadCommandError`: what a connection's end logs, with the
/// connection's ID, and which counter it moves. The refused logins' lines and
/// the idle one are a Go server's.
#[test]
fn a_connections_end_is_logged_and_counted_as_in_go() {
    let sink = Arc::new(tidb_log::MemorySink::default());
    let config = tidb_log::Config { level: "info".into(), disable_timestamp: true, ..Default::default() };
    let (logger, _) = tidb_log::init_test_logger(sink.clone(), &config).unwrap();
    let _restore = tidb_log::replace_globals(logger);
    let counters = || {
        let ended = |kind| tidb_metrics::server::DISCONNECTION_TOTAL.with_label_values(&[kind]).get();
        [tidb_metrics::server::HANDSHAKE_ERROR_TOTAL.get(), ended("ok"), ended("error"), ended("undetermined")]
    };
    let unknown_database = || {
        MysqlError::new(1049, *b"42000", "Unknown database 'no_such_db'")
            .with_identity(Some(tidb_infoschema::infoschema_errors::ERR_DATABASE_NOT_EXISTS.identity()))
    };
    let denied = "[server:1045]Access denied for user 'alice'@'127.0.0.1' (using password: YES)";
    // The client's last act, the refusal of its session, and Go's lines and
    // counts: handshake errors, then `ok`, `error` and `undetermined` ends.
    for (act, refusal, lines, counted) in [
        (
            "a wrong password",
            None,
            vec![
                format!("[WARN] [\"open new session or authentication failure\"] [conn=ID] [error=\"{denied}\"]"),
                format!("[WARN] [\"Server.onConn handshake\"] [conn=ID] [error=\"{denied}\"] [\"remote addr\"=ADDR]"),
            ],
            [1, 0, 0, 0],
        ),
        (
            "a session that does not open",
            Some(unknown_database()),
            vec![
                "[WARN] [\"open new session or authentication failure\"] [conn=ID] [error=\"[schema:1049]Unknown database 'no_such_db'\"]".to_owned(),
                "[WARN] [\"Server.onConn handshake\"] [conn=ID] [error=\"[schema:1049]Unknown database 'no_such_db'\"] [\"remote addr\"=ADDR]".to_owned(),
            ],
            [1, 0, 0, 0],
        ),
        (
            "idle",
            None,
            vec!["[INFO] [\"read packet timeout, close this connection\"] [conn=ID] [idle=TIME] [waitTimeout=1] [error=".to_owned()],
            [0, 0, 1, 0],
        ),
        ("a quit", None, vec![], [0, 1, 0, 0]),
        ("a hang-up", None, vec![], [0, 0, 1, 0]),
    ] {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let start = sink.string().len();
        let before = counters();
        let refused = refusal.is_some();
        let worker = std::thread::spawn(move || {
            let (stream, peer_addr) = listener.accept().unwrap();
            let report = serve_mysql_connection(
                stream,
                peer_addr,
                ConnectionCancellation::default(),
                &EndingFactory { refusal },
                &users(),
                &Arc::new(ConnectionTracker::default()),
                DEFAULT_MAX_ALLOWED_PACKET,
            );
            drop(report);
        });
        let mut client = TcpStream::connect(address).unwrap();
        let client_addr = client.local_addr().unwrap().to_string();
        let mut reader = PacketReader::new(client.try_clone().unwrap());
        let password: &[u8] = if act == "a wrong password" { b"wrong" } else { b"secret" };
        authenticate(&mut client, &mut reader, "alice", password);
        reader.set_sequence(2);
        let answer = reader.read_packet().unwrap();
        assert_eq!(answer[0] == 0, act != "a wrong password" && !refused, "{act}: {answer:?}");
        match act {
            "a quit" => write_packet(&mut client, 0, &[ComQuit]),
            "a hang-up" => {
                drop(reader);
                drop(client);
            }
            _ => {}
        }
        worker.join().unwrap();

        let after = counters();
        let moved: Vec<_> = after.iter().zip(before).map(|(after, before)| *after as i64 - before as i64).collect();
        assert_eq!(moved, counted, "{act}: handshake errors, ends ok, error, undetermined");
        let log = sink.string()[start..].to_owned();
        let logged: Vec<_> = log.lines().filter(|line| ["connection\"]", "onConn", "open new session", "user authplugin"].iter().any(|part| line.contains(part))).collect();
        assert_eq!(logged.len(), lines.len(), "{act}: {log}");
        for (line, want) in logged.iter().zip(&lines) {
            // A line is `[LEVEL] [file:line] ["message"] [field=value]…`.
            for part in want.split("] [").map(|part| part.trim_matches(['[', ']'])) {
                let part = part.replace("ADDR", &client_addr);
                let part = part.trim_end_matches("ID").trim_end_matches("TIME");
                assert!(line.contains(part), "{act}: {part} in {line}");
            }
        }
    }
}
