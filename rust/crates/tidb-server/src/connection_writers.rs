// Copyright 2025 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// See the License for the specific language governing permissions and
// limitations under the License.

//! How a served answer reaches the client socket.
//!
//! Every OK, EOF, ERR and result-set packet a connection writes leaves through
//! this module, so the framing rules — sequence numbering, the `protocol_41`
//! split, and the fact that a status word is only ever read from live session
//! facts (see [`WireStatus`]) — live in exactly one place.

use std::io::Write;
use tidb_format_textrow::result_encoder::ResultEncoder;

use crate::error_packet::encode_error_packet;
use crate::resultset::encode_ok_packet;
use tidb_server_internal_column::ColumnInfo;
use crate::error_packet::ErrorPacket;
use crate::resultset::OkPacket;
use tidb_protocol::PacketIoWriter;
use tidb_protocol::PacketWriter;
use crate::resultset::ResultSetOptions;

use crate::mysql_connection::MysqlConnectionError;
use crate::mysql_tls::ClientStream;
use crate::resultset_writer::ResultSetSink;
use tidb_terror::MysqlError;
use tidb_variable::wire_status::WireStatus;

/// Writes an OK packet with the Go-compatible length-encoded info string.
fn push_lenenc_u64_buf(buf: &mut [u8], pos: &mut usize, value: u64) {
    let (bytes, len) = tidb_server_internal_dump::length_encoded_int(value);
    buf[*pos..*pos + len].copy_from_slice(&bytes[..len]);
    *pos += len;
}

pub(crate) fn write_affected_rows_ok_with_info<O: ConnectionPacketOutput + ?Sized>(
    output: &mut O,
    sequence: u8,
    affected_rows: u64,
    last_insert_id: u64,
    status: WireStatus,
    warnings: u16,
    protocol_41: bool,
    info: &[u8],
) -> Result<(), MysqlConnectionError> {
    // Fast path: encode OK packet directly on the stack (max header + ints + status + warnings = 23 bytes + 9 + info).
    if info.len() <= 96 {
        let mut buf = [0u8; 128];
        let mut pos = 0usize;
        buf[pos] = 0x00; // OK_HEADER
        pos += 1;
        push_lenenc_u64_buf(&mut buf, &mut pos, affected_rows);
        push_lenenc_u64_buf(&mut buf, &mut pos, last_insert_id);
        if protocol_41 {
            buf[pos..pos + 2].copy_from_slice(&status.bits().to_le_bytes());
            pos += 2;
            buf[pos..pos + 2].copy_from_slice(&warnings.to_le_bytes());
            pos += 2;
        }
        if !info.is_empty() {
            push_lenenc_u64_buf(&mut buf, &mut pos, info.len() as u64);
            buf[pos..pos + info.len()].copy_from_slice(info);
            pos += info.len();
        }
        return write_payload(output, sequence, &buf[..pos]);
    }
    let payload = encode_ok_packet(&OkPacket {
        affected_rows,
        last_insert_id,
        status_flags: status.bits(),
        warnings,
        // Go `writeOKWith` appends `StmtCtx.GetMessage()` here whenever the
        // statement set one; MySQL renders it after the row counts.
        info: info.to_vec(),
        protocol_41,
    });
    write_payload(output, sequence, &payload)
}

/// Go `mysql.ErrMalformPacket` as `clientConn.writeError` sends it.
pub(crate) fn write_malformed_packet<O: ConnectionPacketOutput + ?Sized>(
    output: &mut O,
    protocol_41: bool,
) -> Result<(), MysqlConnectionError> {
    write_query_error(output, &MysqlError::unknown(tidb_mysql::errors::ERR_MALFORM_PACKET), protocol_41)
}

/// An error of Go's `mysql.NewErr` / `mysql.NewErrf` as `clientConn.writeError`
/// answers it: only a `*terror.Error` keeps its code there, so the client
/// reads 1105 and the error's whole `Error()` text, code and state included.
pub(crate) fn plain_mysql_error(error: &tidb_mysql::errors::SqlError) -> MysqlError {
    MysqlError::unknown(error.to_string())
}

/// Go `TiDBContext.Prepare`: every parameter is described by
/// `&column.Info{Type: mysql.TypeBlob}`.
pub(crate) fn prepared_parameter_column() -> ColumnInfo {
    ColumnInfo {
        schema: Default::default(),
        table: Default::default(),
        org_table: Default::default(),
        name: Default::default(),
        org_name: Default::default(),
        column_length: 0,
        charset: 0,
        flag: 0,
        decimal: 0,
        type_code: tidb_server_internal_column::TYPE_BLOB,
        default_value: None,
    }
}

/// Writes one packet with an explicit sequence number.
pub(crate) fn write_packet_to<O: ConnectionPacketOutput + ?Sized>(
    output: &mut O,
    sequence: u8,
    payload: &[u8],
) -> Result<(), MysqlConnectionError> {
    output
        .write_packet(sequence, payload)
        .map(|_| ())
        .map_err(|error| MysqlConnectionError::PartialResult(error.to_string()))
}

/// Writes the terminal EOF (or its deprecate-EOF OK form) carrying the given
/// options' status flags.
pub(crate) fn write_eof_or_ok<O: ConnectionPacketOutput + ?Sized>(
    output: &mut O,
    sequence: u8,
    options: &ResultSetOptions,
) -> Result<(), MysqlConnectionError> {
    let mut payload = Vec::new();
    crate::resultset::append_eof_packet(&mut payload, options);
    write_packet_to(output, sequence, &payload)
}

pub(crate) fn write_unknown_statement<O: ConnectionPacketOutput + ?Sized>(
    output: &mut O,
    statement_id: u32,
    command: &str,
    protocol_41: bool,
) -> Result<(), MysqlConnectionError> {
    // Go names the command with the same short token it passes to
    // `mysql.NewErr(mysql.ErrUnknownStmtHandler, strconv.Itoa(stmtID), ...)`:
    // `stmt_execute`, `stmt_reset`, `stmt_fetch`, `stmt_send_longdata`.
    let error = tidb_mysql::errors::SqlError::new(
        tidb_mysql::errors::errcode::ErrUnknownStmtHandler,
        &[statement_id.to_string().into(), command.into()],
    );
    write_query_error(output, &plain_mysql_error(&error), protocol_41)
}

/// Writes the bare OK packet Go's `writeOK` answers `COM_PING`, `COM_INIT_DB`,
/// the post-authentication handshake, and `BEGIN`/`COMMIT`/`ROLLBACK` with.
///
/// Go's `writeOK` is exactly `writeOkWith(ctx, mysql.OKHeader, true,
/// cc.ctx.Status())` (`pkg/server/conn.go:1685`): one live status read, no
/// per-command variant. Transaction control needs no writer of its own for the
/// same reason -- the session has already applied the statement by the time
/// this runs, so its status IS the transaction state, and there is no second
/// flag to keep in step with it.
///
/// None of these commands runs a statement, so none resets the warning buffer
/// and each reports what the preceding statement left: Go's `writeOkWith`
/// reads `cc.ctx.LastMessage()`, `AffectedRows()`, `LastInsertID()` and
/// `WarningCount()` at that moment, so a comment-only query after a
/// three-row INSERT answers `3 rows affected, Records: 3 ...`.
pub(crate) fn write_ok<O: ConnectionPacketOutput + ?Sized, S: crate::driver::QuerySession + ?Sized>(
    output: &mut O,
    sequence: u8,
    session: &S,
    protocol_41: bool,
) -> Result<(), MysqlConnectionError> {
    let payload = encode_ok_packet(&OkPacket {
        affected_rows: session.affected_rows(),
        last_insert_id: session.last_insert_id(),
        status_flags: session.wire_status().bits(),
        warnings: session.warning_count(),
        info: session.statement_info(),
        protocol_41,
    });
    write_payload(output, sequence, &payload)
}

/// The only connection-lifetime part of an OK/EOF packet: what the client
/// negotiated at handshake.
///
/// Every [`ResultSetOptions`] this connection builds is built here, and this is
/// the one place a `status_flags` field is filled -- from a [`WireStatus`],
/// which cannot be a literal. That is the whole point: a fourth hardcoded
/// `SERVER_STATUS_AUTOCOMMIT` has nowhere to go.
#[derive(Clone, Copy)]
pub(crate) struct WireFraming {
    pub(crate) deprecate_eof: bool,
    pub(crate) protocol_41: bool,
}

impl WireFraming {
    /// `encoder` is Go's `clientConn.rsEncoder`: the connection's
    /// `@@character_set_results` policy, which `initResultEncoder` refreshes
    /// once per COMMAND rather than caching for the connection -- the
    /// variable can be `SET` between two statements, and the second one must
    /// go out in the new charset.
    pub(crate) fn result_set(
        self,
        status: WireStatus,
        warnings: u16,
        encoder: ResultEncoder,
    ) -> ResultSetOptions {
        self.result_set_with_output(status, warnings, 0, 0, Vec::new(), encoder)
    }

    /// Builds result-set framing while preserving the statement values that
    /// Go's `writeEOF` forwards to its deprecated-EOF OK packet.
    pub(crate) fn result_set_with_output(
        self,
        status: WireStatus,
        warnings: u16,
        affected_rows: u64,
        last_insert_id: u64,
        info: Vec<u8>,
        encoder: ResultEncoder,
    ) -> ResultSetOptions {
        ResultSetOptions {
            affected_rows,
            last_insert_id,
            info,
            status_flags: status.bits(),
            warnings,
            deprecate_eof: self.deprecate_eof,
            protocol_41: self.protocol_41,
            result_encoder: encoder,
        }
    }
}

tidb_goruntime::goroutine_local! {
    /// The query failure the running command wrote to its client. A
    /// connection's commands run on one goroutine, so the slot is the
    /// connection's (writing the failure may suspend it); the command loop takes it for Go's `command dispatched
    /// failed` log once the command ends.
    static QUERY_FAILURE: std::cell::RefCell<Option<MysqlError>> =
        const { std::cell::RefCell::new(None) };
}

fn record_query_failure(error: &MysqlError) {
    QUERY_FAILURE.with(|slot| *slot.borrow_mut() = Some(error.clone()));
}

/// Takes the failure the current command wrote, if any.
pub(crate) fn take_query_failure() -> Option<MysqlError> {
    QUERY_FAILURE.with(|slot| slot.borrow_mut().take())
}

pub(crate) fn write_query_error<O: ConnectionPacketOutput + ?Sized>(
    output: &mut O,
    error: &MysqlError,
    protocol_41: bool,
) -> Result<(), MysqlConnectionError> {
    write_query_error_at(output, 1, error, protocol_41)
}

pub(crate) fn write_query_error_at<O: ConnectionPacketOutput + ?Sized>(
    output: &mut O,
    sequence: u8,
    error: &MysqlError,
    protocol_41: bool,
) -> Result<(), MysqlConnectionError> {
    if !error.is_result_undetermined() {
        record_query_failure(error);
    }
    write_sql_error(output, sequence, error, protocol_41)
}

/// Go `clientConn.writeError`, for a command's error or a connection's.
pub(crate) fn write_sql_error<O: ConnectionPacketOutput + ?Sized>(
    output: &mut O,
    sequence: u8,
    error: &MysqlError,
    protocol_41: bool,
) -> Result<(), MysqlConnectionError> {
    // The undetermined verdict is refused here rather than at each call site,
    // so no answer path can write it by omission. Go `pkg/server/conn.go:1288`
    // reaches the same place by testing the error once, in the command loop,
    // for every command alike.
    if error.is_result_undetermined() {
        return Err(MysqlConnectionError::ResultUndetermined(
            error.message.clone(),
        ));
    }
    write_error(
        output,
        sequence,
        error.code,
        error.state,
        error.message.as_bytes(),
        protocol_41,
    )
}

#[cfg(test)]
mod query_failure_tests {
    use super::{record_query_failure, take_query_failure};
    use tidb_terror::MysqlError;

    /// Connections share worker threads: a failure one writes while another
    /// waits for its client is the first one's alone.
    #[test]
    fn a_failure_belongs_to_its_own_connection() {
        let connections: Vec<_> = (0..64_u16)
            .map(|code| {
                tidb_goruntime::go::spawn(move || {
                    record_query_failure(&MysqlError::new(code, *b"HY000", "refused"));
                    tidb_goruntime::proc::sleep(std::time::Duration::from_millis(5));
                    take_query_failure().map(|error| error.code)
                })
            })
            .collect();
        for (code, connection) in connections.into_iter().enumerate() {
            assert_eq!(connection.join().unwrap(), Some(u16::try_from(code).unwrap()));
        }
    }
}

/// Go's `errno.ErrAccessDenied` template, `pkg/parser/mysql/errname.go`:
/// `"Access denied for user '%-.48s'@'%-.64s' (using password: %s)"`.
/// `using_password` is `"YES"`/`"NO"` and is `"NO"` ONLY when the client sent
/// zero auth-response bytes (`pkg/server/conn.go`'s `hasPassword` — the same
/// rule at every one of Go's call sites, `pkg/server/conn.go`,
/// `pkg/privilege/privileges/privileges.go`, `pkg/session/session.go`: it
/// reflects what the CLIENT sent, not whether the account itself has a
/// password configured).
pub(crate) fn access_denied_message(user: &str, host: &str, auth_response: &[u8]) -> String {
    let using_password = if auth_response.is_empty() {
        "NO"
    } else {
        "YES"
    };
    format!("Access denied for user '{user}'@'{host}' (using password: {using_password})")
}

/// Go's `mysql.ErrAccountHasBeenLocked` template
/// (`pkg/errno/errname.go`): `"Access denied for user '%s'@'%s'. Account is
/// locked."`.
pub(crate) fn account_locked_message(user: &str, host: &str) -> String {
    format!("Access denied for user '{user}'@'{host}'. Account is locked.")
}

pub(crate) fn write_error<O: ConnectionPacketOutput + ?Sized>(
    output: &mut O,
    sequence: u8,
    code: u16,
    state: [u8; 5],
    message: impl AsRef<[u8]>,
    protocol_41: bool,
) -> Result<(), MysqlConnectionError> {
    // Go defers the counter update before writing, so a socket write failure
    // still counts the ERR packet the server attempted to return.
    crate::query_metrics::record_error();
    output.record_client_error(code);
    let message = message.as_ref();
    let extended = std::str::from_utf8(message).ok().map(|message| {
        let mut error = tidb_mysql::errors::SqlError {
            code,
            message: message.to_owned(),
            state: "HY000",
            identity: None,
        };
        tidb_errmsg::extend(Some(&mut error));
        error.message
    });
    // An excerpt of the client's SQL (a parse error's `near` text) carries a
    // byte that is not UTF-8 as its `raw_bytes` escape; Go sends the bytes.
    let message = extended
        .as_deref()
        .map(tidb_hack::raw_bytes::str_to_bytes)
        .unwrap_or(std::borrow::Cow::Borrowed(message));
    let payload = encode_error_packet(&ErrorPacket::new(code, state, message, protocol_41));
    write_payload(output, sequence, &payload)
}

pub(crate) fn write_payload<O: ConnectionPacketOutput + ?Sized>(
    output: &mut O,
    sequence: u8,
    payload: &[u8],
) -> Result<(), MysqlConnectionError> {
    output.write_packet(sequence, payload).map(|_| ())
}

/// One connection-owned logical-packet output.
///
/// Authentication uses the raw stream. After the authentication OK, the same
/// response encoders use [`PacketIoWriter`] through this boundary, so packet
/// framing and negotiated compression cannot diverge by command type.
pub(crate) trait ConnectionPacketOutput {
    fn write_packet(&mut self, sequence: u8, payload: &[u8]) -> Result<u8, MysqlConnectionError>;

    /// Records one client-visible ERR packet. Capture outputs keep the no-op
    /// default; an authenticated connection attaches its user/host identity.
    fn record_client_error(&self, _code: u16) {}

    fn record_client_warning(&self, _code: u16) {}

    fn compressed_sequence(&self) -> Option<u8> {
        None
    }

    fn set_compressed_sequence(&mut self, _sequence: u8) {}

}

impl ConnectionPacketOutput for ClientStream {
    fn write_packet(&mut self, sequence: u8, payload: &[u8]) -> Result<u8, MysqlConnectionError> {
        let mut writer = PacketWriter::with_sequence(self, sequence);
        writer.write_packet(payload)?;
        writer.flush()?;
        crate::packet_io::count_written(payload.len() + 4);
        Ok(writer.sequence())
    }
}

/// The identity behind a packet stream that Go's `writeError` /
/// `writeOkWith` count client errors and warnings under
/// (`errno.IncrementError(code, cc.user, cc.peerHost)`). A stream with no
/// connection identity counts nothing.
pub(crate) trait ClientErrorRecorder {
    fn record_client_error(&self, _code: u16) {}

    fn record_client_warning(&self, _code: u16) {}
}

impl ClientErrorRecorder for ClientStream {}

impl ClientErrorRecorder for crate::client_socket::ClientSocket {}

impl ClientErrorRecorder for Vec<u8> {}

impl<W: Write + ClientErrorRecorder> ConnectionPacketOutput for PacketIoWriter<W> {
    fn record_client_error(&self, code: u16) {
        self.get_ref().record_client_error(code);
    }

    fn record_client_warning(&self, code: u16) {
        self.get_ref().record_client_warning(code);
    }

    fn write_packet(&mut self, sequence: u8, payload: &[u8]) -> Result<u8, MysqlConnectionError> {
        self.set_sequence(sequence);
        self.write_packet(payload)?;
        crate::packet_io::count_written(payload.len() + 4);
        let next_sequence = self.sequence();
        self.flush()?;
        Ok(next_sequence)
    }

    fn compressed_sequence(&self) -> Option<u8> {
        PacketIoWriter::compressed_sequence(self)
    }

    fn set_compressed_sequence(&mut self, sequence: u8) {
        PacketIoWriter::set_compressed_sequence(self, sequence);
    }
}

pub(crate) struct TcpResultSetSink<'a, W: Write> {
    output: &'a mut PacketIoWriter<W>,
    sequence: u8,
    /// PacketIoWriter owns the bytes; the result sink only bounds admission.
    /// Count headers too so even empty logical packets eventually flush.
    pending_bytes: usize,
}

/// Coalesced frames leave for the wire once this many bytes queue up, so a
/// huge result set streams instead of accumulating without bound.
const SINK_COALESCE_FLUSH_BYTES: usize = 256 * 1024;

// Go PacketIO's bufio.Writer bypasses staging for frames larger than 16 KiB.
const DIRECT_WRITE_PAYLOAD_LIMIT: usize = 16 * 1024 - 4;

impl<'a, W: Write> TcpResultSetSink<'a, W> {
    pub(crate) const fn new(output: &'a mut PacketIoWriter<W>, sequence: u8) -> Self {
        Self {
            output,
            sequence,
            pending_bytes: 0,
        }
    }

    /// The sequence the NEXT packet on this connection must carry — a
    /// multi-statement COM_QUERY's later results continue the numbering
    /// rather than restarting it.
    pub(crate) const fn next_sequence(&self) -> u8 {
        self.sequence
    }

    /// Sends any remaining frames and flushes the transport.
    fn flush_pending(&mut self) -> Result<(), MysqlError> {
        if self.pending_bytes == 0 {
            return Ok(());
        }
        let result = self.output.flush();
        crate::packet_io::count_written(self.pending_bytes);
        self.pending_bytes = 0;
        Ok(result.map_err(|error| error.to_string())?)
    }
}

impl<W: Write> ResultSetSink for TcpResultSetSink<'_, W> {
    fn write_payload(&mut self, payload: &[u8]) -> Result<(), MysqlError> {
        // A compressed flush synchronizes PacketIoWriter's inner/outer
        // counters. Preserve this response's logical sequence across bounded
        // flushes, just as the former connection-output adapter did.
        self.output.set_sequence(self.sequence);
        let result = if payload.len() > DIRECT_WRITE_PAYLOAD_LIMIT {
            self.output.write_packet(payload)
        } else {
            self.output.buffer_packet(payload)
        };
        result.map_err(|error| error.to_string())?;
        self.sequence = self.output.sequence();
        self.pending_bytes += payload.len().saturating_add(4);
        if self.pending_bytes >= SINK_COALESCE_FLUSH_BYTES {
            self.flush_pending()?;
        }
        Ok(())
    }

    fn flush(&mut self) -> Result<(), MysqlError> {
        self.flush_pending()
    }
}

#[cfg(test)]
mod tests {
    use super::{write_error, ConnectionPacketOutput};
    use crate::mysql_connection::MysqlConnectionError;
    use tidb_config::config_tree::config::{get_global_config, store_global_config};
    use tidb_config::config_tree::{Config, ErrorMessageExtension};

    #[test]
    fn result_sink_streams_wide_packets_after_pending_frames() {
        use super::{TcpResultSetSink, DIRECT_WRITE_PAYLOAD_LIMIT};
        use crate::resultset_writer::ResultSetSink;
        use tidb_protocol::{CompressionAlgorithm, PacketIoReader, PacketIoWriter};

        let small = vec![b's'; DIRECT_WRITE_PAYLOAD_LIMIT];
        let wide = vec![b'w'; DIRECT_WRITE_PAYLOAD_LIMIT + 1];
        let mut output = PacketIoWriter::new(Vec::new(), CompressionAlgorithm::None).unwrap();
        let mut sink = TcpResultSetSink::new(&mut output, 254);
        sink.write_payload(&small).unwrap();
        assert!(sink.output.get_ref().is_empty());
        sink.write_payload(&wide).unwrap();
        assert_eq!(sink.output.get_ref().len(), small.len() + wide.len() + 8);
        assert_eq!(sink.next_sequence(), 0);
        sink.write_payload(b"terminal").unwrap();
        sink.flush().unwrap();

        let bytes = output.into_inner();
        let mut reader =
            PacketIoReader::new(bytes.as_slice(), CompressionAlgorithm::None).unwrap();
        reader.set_sequence(254);
        for expected in [small.as_slice(), wide.as_slice(), b"terminal"] {
            assert_eq!(reader.read_packet().unwrap(), expected);
        }
        assert_eq!(reader.sequence(), 1);
    }

    #[test]
    fn result_sink_keeps_sequences_across_bounded_compressed_flushes() {
        use super::{TcpResultSetSink, SINK_COALESCE_FLUSH_BYTES};
        use crate::resultset_writer::ResultSetSink;
        use std::io::Cursor;
        use tidb_protocol::CompressionAlgorithm;
        use tidb_protocol::PacketIoReader;
        use tidb_protocol::PacketIoWriter;

        let large = vec![b'x'; SINK_COALESCE_FLUSH_BYTES];
        for algorithm in [
            CompressionAlgorithm::None,
            CompressionAlgorithm::Zlib,
            CompressionAlgorithm::Zstd,
        ] {
            let mut output = PacketIoWriter::new(Vec::new(), algorithm).unwrap();
            let mut sink = TcpResultSetSink::new(&mut output, 254);
            sink.write_payload(b"metadata").unwrap();
            assert!(sink.output.get_ref().is_empty());
            sink.write_payload(&large).unwrap();
            assert!(!sink.output.get_ref().is_empty());
            assert_eq!(sink.next_sequence(), 0);
            sink.write_payload(b"").unwrap();
            sink.write_payload(b"terminal").unwrap();
            sink.flush().unwrap();
            assert_eq!(sink.next_sequence(), 2);
            drop(sink);
            let mut reader =
                PacketIoReader::new(Cursor::new(output.into_inner()), algorithm).unwrap();
            reader.set_sequence(254);
            for expected in [b"metadata".as_slice(), large.as_slice(), b"", b"terminal"] {
                assert_eq!(reader.read_packet().unwrap(), expected);
            }
            assert_eq!(reader.sequence(), 2);
        }
    }

    #[derive(Default)]
    struct CapturingOutput {
        payload: Vec<u8>,
        recorded_errors: tidb_goruntime::sync::Mutex<Vec<u16>>,
    }

    impl ConnectionPacketOutput for CapturingOutput {
        fn write_packet(
            &mut self,
            sequence: u8,
            payload: &[u8],
        ) -> Result<u8, MysqlConnectionError> {
            self.payload = payload.to_vec();
            Ok(sequence.wrapping_add(1))
        }

        fn record_client_error(&self, code: u16) {
            self.recorded_errors.lock().unwrap().push(code);
        }
    }

    struct ConfigRestore(Option<std::sync::Arc<Config>>);

    impl Drop for ConfigRestore {
        fn drop(&mut self) {
            if let Some(config) = self.0.take() {
                store_global_config(config);
            }
        }
    }

    #[test]
    fn error_packets_apply_configured_suffixes_and_preserve_raw_bytes() {
        if crate::isolate_process_globals() {
            return;
        }
        let _restore = ConfigRestore(Some(get_global_config().into()));
        let mut config = (*get_global_config()).clone();
        config.error_message_extensions = vec![ErrorMessageExtension {
            pattern: "^Access denied$".to_owned(),
            suffix: "see the operator guide.".to_owned(),
            ..Default::default()
        }];
        store_global_config(config);

        let mut output = CapturingOutput::default();
        write_error(&mut output, 1, 1045, *b"28000", "Access denied.", true).unwrap();
        assert_eq!(&output.payload[9..], b"Access denied.");

        write_error(&mut output, 1, 1045, *b"28000", "Access denied", true).unwrap();
        assert_eq!(
            &output.payload[9..],
            b"Access denied, see the operator guide."
        );

        write_error(&mut output, 1, 1105, *b"HY000", [0xff, 0xfe], true).unwrap();
        assert_eq!(&output.payload[9..], &[0xff, 0xfe]);
        assert_eq!(*output.recorded_errors.lock().unwrap(), [1045, 1045, 1105]);
    }
}
