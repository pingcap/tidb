//! Helpers of several `tidb-server` integration tests.

use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use tidb_mysql::consts::ComQuery;
use tidb_protocol::{PacketReader, PacketWriter};
use tidb_goruntime::sync::Mutex;
use tidb_server::{ConfiguredUserStore, QueryResult, QuerySession, QuerySessionFactory, SessionContext};
use tidb_session::domain::mock_store::MockStoreDomain;
use tidb_terror::MysqlError;

pub(crate) fn write_packet(stream: &mut impl std::io::Write, sequence: u8, payload: &[u8]) {
    let mut writer = PacketWriter::with_sequence(stream, sequence);
    writer.write_packet(payload).unwrap();
    writer.flush().unwrap();
}

/// Go's server over a mock store whose node authenticates against, and keeps
/// its accounts in, `store`: connections are served from its session factory.
pub(crate) fn node_over(store: &ConfiguredUserStore) -> Arc<MockStoreDomain> {
    MockStoreDomain::create_with_users(Arc::new(store.clone()))
        .expect("boot the server's store")
}

/// A client that trusts exactly the certificate the server was given, so the
/// handshake proves the server's material rather than a disabled verifier.
pub(crate) fn client_session(cert_path: &Path) -> rustls::ClientConnection {
    let mut roots = rustls::RootCertStore::empty();
    let file = std::fs::File::open(cert_path).expect("open certificate");
    for certificate in rustls_pemfile::certs(&mut std::io::BufReader::new(file)) {
        roots
            .add(certificate.expect("PEM certificate"))
            .expect("trust the server certificate");
    }
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let config = rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .expect("protocol versions")
        .with_root_certificates(roots)
        .with_no_client_auth();
    rustls::ClientConnection::new(
        Arc::new(config),
        "localhost".try_into().expect("server name"),
    )
    .expect("client session")
}

pub(crate) fn write_self_signed_pem(directory: &Path) -> (PathBuf, PathBuf) {
    let certified = rcgen::generate_simple_self_signed(vec!["localhost".to_owned()])
        .expect("generate certificate");
    let cert_path = directory.join("cert.pem");
    let key_path = directory.join("key.pem");
    std::fs::write(&cert_path, certified.cert.pem()).expect("write certificate");
    std::fs::write(&key_path, certified.signing_key.serialize_pem()).expect("write key");
    (cert_path, key_path)
}

pub(crate) fn temporary_directory(label: &str) -> PathBuf {
    let directory = std::env::temp_dir().join(format!(
        "tidb-{label}-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("clock")
            .as_nanos()
    ));
    std::fs::create_dir_all(&directory).expect("create temporary directory");
    directory
}

pub(crate) fn response_header(capability: u32, collation: u8) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(32);
    bytes.extend_from_slice(&capability.to_le_bytes());
    bytes.extend_from_slice(&0_u32.to_le_bytes());
    bytes.push(collation);
    bytes.extend_from_slice(&[0; 23]);
    bytes
}

/// Reads a protocol length-encoded string, including the multi-byte length
/// prefixes a value longer than 250 bytes uses -- `SHOW CREATE TABLE` and
/// `sql_mode` both produce those.
pub(crate) fn read_length_encoded_string(packet: &mut &[u8]) -> Vec<u8> {
    let first = packet[0];
    let (length, header) = match first {
        // 0xfb is the protocol's NULL marker. `read_text_value` distinguishes
        // it; a caller that reaches here for a NULL reads an empty value.
        0xfb => (0, 1),
        0xfc => (
            usize::from(u16::from_le_bytes([packet[1], packet[2]])),
            3,
        ),
        0xfd => (
            u32::from_le_bytes([packet[1], packet[2], packet[3], 0]) as usize,
            4,
        ),
        0xfe => (
            usize::try_from(u64::from_le_bytes(
                packet[1..9].try_into().expect("eight length bytes"),
            ))
            .expect("a length that fits this platform"),
            9,
        ),
        other => (usize::from(other), 1),
    };
    *packet = &packet[header..];
    let (value, remaining) = packet.split_at(length);
    *packet = remaining;
    value.to_vec()
}

/// Reads one value of a TEXT result-set row, where NULL is its own 0xfb
/// marker rather than a zero-length string.
pub(crate) fn read_text_value(packet: &mut &[u8]) -> String {
    if packet[0] == 0xfb {
        *packet = &packet[1..];
        return "NULL".to_owned();
    }
    String::from_utf8_lossy(&read_length_encoded_string(packet)).into_owned()
}

/// Sends one ComQuery expected to answer with an OK packet (a write or DDL)
/// and returns its `affected_rows`.
pub(crate) fn run_write(client: &mut TcpStream, reader: &mut PacketReader<TcpStream>, sql: &str) -> u64 {
    let mut command = vec![ComQuery];
    command.extend_from_slice(sql.as_bytes());
    write_packet(client, 0, &command);
    reader.set_sequence(1);
    let packet = reader.read_packet().unwrap();
    assert_eq!(packet[0], 0x00, "{sql} expected an OK packet, got: {packet:?}");
    // OK payload: header 0x00, length-encoded affected_rows, ...
    let affected = packet[1];
    assert!(affected < 0xfb, "test writes report small counts");
    u64::from(affected)
}

/// Sends one ComQuery and reads its (deprecate-EOF) text result set:
/// column-count, column definitions, rows, terminal OK-with-0xFE-header.
/// Returns each row's columns as strings.
pub(crate) fn run_query(
    client: &mut TcpStream,
    reader: &mut PacketReader<TcpStream>,
    sql: &str,
) -> Vec<Vec<String>> {
    let mut command = vec![ComQuery];
    command.extend_from_slice(sql.as_bytes());
    write_packet(client, 0, &command);
    reader.set_sequence(1);

    let first = reader.read_packet().unwrap();
    assert_ne!(first[0], 0xff, "{sql} errored: {first:?}");
    let column_count = usize::from(first[0]);
    assert!(column_count > 0, "the pipeline answers with result sets");
    for _ in 0..column_count {
        let _column_definition = reader.read_packet().unwrap();
    }
    let mut rows = Vec::new();
    loop {
        let packet = reader.read_packet().unwrap();
        // Go dumpLengthEncodedInt uses 0xfe for a row cell only at
        // lengths >= 2^24. An OK-as-EOF may carry DML's info string and
        // exceed 13 bytes; its size is not the legacy EOF packet size.
        if packet[0] == 0xfe && packet.len() < (1 << 24) {
            break;
        }
        assert_ne!(packet[0], 0xff, "query {sql} failed while streaming: {packet:?}");
        let mut remaining = packet.as_slice();
        let mut row = Vec::new();
        for _ in 0..column_count {
            row.push(read_text_value(&mut remaining));
        }
        rows.push(row);
    }
    rows
}

/// The salt of a server's greeting.
pub(crate) fn handshake_salt(initial: &[u8]) -> [u8; 20] {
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

/// The account `alice`, whose password is `secret`.
pub(crate) fn alice() -> ConfiguredUserStore {
    ConfiguredUserStore::parse(
        "alice\t%\tmysql_native_password\t*14E65567ABDB5135D0CFD9A70B3032C179A49EE7\n",
    )
    .unwrap()
}

/// A session with a script takes any command text; one that is not SQL stands
/// as a plain statement.
pub(crate) fn any_statement(sql: &str) -> tidb_ast::Stmt {
    tidb_parser::parse(sql).unwrap_or_else(|_| tidb_parser::parse("SELECT 1").expect("a statement"))
}

/// A session of the authentication tests, which issue no statement.
#[derive(Default)]
pub(crate) struct IdleSession;

impl QuerySession for IdleSession {
    fn parse_statement(&mut self, sql: &str) -> Result<tidb_ast::Stmt, MysqlError> {
        Ok(crate::support::any_statement(sql))
    }

    fn execute_stmt<'a>(
        &'a mut self,
        _sql: &str,
        _stmt: &tidb_ast::Stmt,
    ) -> Result<Option<QueryResult<'a>>, MysqlError> {
        unreachable!("no statement is issued by these tests")
    }
}

/// Opens sessions `S` and keeps the context each was opened with.
pub(crate) struct RecordingFactory<S> {
    pub(crate) contexts: Mutex<Vec<SessionContext>>,
    session: std::marker::PhantomData<fn() -> S>,
}

impl<S> Default for RecordingFactory<S> {
    fn default() -> Self {
        Self { contexts: Mutex::default(), session: std::marker::PhantomData }
    }
}

impl<S: QuerySession + Default + 'static> QuerySessionFactory for RecordingFactory<S> {
    type Session = S;

    fn open_session(&self, context: SessionContext) -> Result<S, MysqlError> {
        self.contexts.lock().unwrap().push(context);
        Ok(S::default())
    }
}

/// A `HandshakeResponse41` of `user`, whose client offers `plugin` and answers
/// `auth`; with `ClientConnectAtts` among the `extra` capabilities, it carries
/// no attribute.
pub(crate) fn handshake_response(user: &str, plugin: &str, auth: &[u8], extra: u32) -> Vec<u8> {
    use tidb_mysql::consts::{ClientConnectAtts, ClientDeprecateEOF, ClientPluginAuth, ClientProtocol41, ClientSecureConnection};
    let capabilities = ClientProtocol41 | ClientSecureConnection | ClientPluginAuth | ClientDeprecateEOF | extra;
    let mut response = Vec::new();
    response.extend_from_slice(&capabilities.to_le_bytes());
    response.extend_from_slice(&(tidb_protocol::DEFAULT_MAX_ALLOWED_PACKET as u32).to_le_bytes());
    response.push(46);
    response.extend_from_slice(&[0; 23]);
    response.extend_from_slice(user.as_bytes());
    response.push(0);
    response.push(u8::try_from(auth.len()).unwrap());
    response.extend_from_slice(auth);
    response.extend_from_slice(plugin.as_bytes());
    response.push(0);
    if extra & ClientConnectAtts != 0 {
        response.push(0);
    }
    response
}
