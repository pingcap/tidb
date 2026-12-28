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

//! Go `clientConn.writeResultSet` and `writeChunks`: a result set's packets,
//! in the text or the binary protocol.

use std::cell::Cell;
use std::sync::Arc;
use std::time::Duration;

use tidb_chunk::row::Row;
use tidb_format_textrow::result_encoder::ResultEncoder;
use tidb_goruntime::time::Instant;
use tidb_protocol::PacketWriter;
use tidb_server_internal_column::{
    dump_binary_bigint_row, dump_binary_row, dump_text_row, ColumnInfo,
};
use tidb_server_internal_dump::append_length_encoded_int;
use tidb_session::domain::resultset_source::{ResultSetSource, StatementStatus};
use tidb_terror::MysqlError;

use crate::resultset::{append_eof_packet, ResultSetOptions};

/// Where a result set's packets go.
pub trait ResultSetSink {
    /// Go `clientConn.writePacket`: writes one packet, which may stay
    /// buffered until [`Self::flush`].
    fn write_payload(&mut self, payload: &[u8]) -> Result<(), MysqlError>;

    /// Go `clientConn.flush`.
    fn flush(&mut self) -> Result<(), MysqlError> {
        Ok(())
    }
}

/// An in-memory sink of uncompressed MySQL frames.
#[derive(Debug)]
pub struct FramedResultSetSink {
    framed: Vec<u8>,
    sequence: u8,
}

impl FramedResultSetSink {
    /// A sink whose first packet carries `sequence`.
    #[must_use]
    pub fn new(sequence: u8) -> Self {
        Self {
            framed: Vec::new(),
            sequence,
        }
    }

    /// The frames written so far.
    #[must_use]
    pub fn framed(&self) -> &[u8] {
        &self.framed
    }

    /// Takes the frames.
    #[must_use]
    pub fn into_framed(self) -> Vec<u8> {
        self.framed
    }
}

impl ResultSetSink for FramedResultSetSink {
    fn write_payload(&mut self, payload: &[u8]) -> Result<(), MysqlError> {
        let mut writer = PacketWriter::with_sequence(&mut self.framed, self.sequence);
        writer.write_packet(payload).map_err(|error| error.to_string())?;
        self.sequence = writer.sequence();
        Ok(())
    }
}

/// Why a result set was not written whole.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ResultSetWriteError {
    /// The statement's, the encoder's or the sink's error.
    pub cause: MysqlError,
    /// Whether the first `Next` failed, which leaves the client without a
    /// packet of this result: only then may the statement run again.
    pub retryable: bool,
}

impl From<MysqlError> for ResultSetWriteError {
    fn from(cause: MysqlError) -> Self {
        Self {
            cause,
            retryable: false,
        }
    }
}

/// Go `writeResultSet`, and its caller's `defer rs.Close()`: writes `source`
/// in the text or the `binary` protocol, and closes it.
///
/// # Errors
/// The first failure of the statement, an encoder or `sink`.
pub fn write_result_set<S: ResultSetSource, W: ResultSetSink>(
    source: &mut S,
    sink: &mut W,
    options: ResultSetOptions,
    binary: bool,
) -> Result<(), ResultSetWriteError> {
    let mut timer = WriteTimer::default();
    let written = with_payload_buffer(|payload| {
        write_chunks(source, sink, options, binary, payload, &mut timer)?;
        Ok(sink.flush()?)
    });
    timer.finish();
    // Before `Close` finishes the statement and writes its slow log.
    source.add_write_sql_resp_duration(timer.total);
    // The client has its answer: Go drops the error of `rs.Close()`, which
    // the statement recorded.
    let _ = source.close();
    written
}

/// Go `writeChunks`.
fn write_chunks<S: ResultSetSource, W: ResultSetSink>(
    source: &mut S,
    sink: &mut W,
    mut options: ResultSetOptions,
    binary: bool,
    payload: &mut Vec<u8>,
    timer: &mut WriteTimer,
) -> Result<(), ResultSetWriteError> {
    let mut chunk = source.new_write_chunk();
    source.next_chunk(&mut chunk).map_err(|cause| ResultSetWriteError {
        cause,
        retryable: true,
    })?;
    // We need to call Next before we get columns.
    // Otherwise, we will get incorrect columns info.
    let mut rows = RowDumper::new(columns(source)?, options.result_encoder, binary);
    if let Some(status) = source.statement_status() {
        apply_statement_status(&status, &mut options);
    }
    timer.begin();
    write_column_info(&rows.columns, &options.result_encoder, payload, |payload| {
        sink.write_payload(payload)
    })?;
    if !options.deprecate_eof {
        // metadata only needs EOF marker for old clients without ClientDeprecateEOF
        write_eof(sink, &options, payload)?;
    }
    timer.finish();
    while chunk.num_rows() != 0 {
        timer.begin();
        for index in 0..chunk.num_rows() {
            rows.dump(chunk.get_row(index), payload)?;
            sink.write_payload(payload)?;
        }
        timer.finish();
        source.next_chunk(&mut chunk)?;
    }
    source.finish()?;
    if let Some(status) = source.statement_status() {
        apply_statement_status(&status, &mut options);
    }
    timer.begin();
    write_eof(sink, &options, payload)?;
    timer.finish();
    Ok(())
}

/// Go `tidbResultSet.Columns`: a cached prepared plan's column descriptions
/// are converted by its first execution and reused after.
fn columns(source: &mut impl ResultSetSource) -> Result<Arc<Vec<ColumnInfo>>, MysqlError> {
    let slot = source.column_infos();
    if let Some(columns) = slot.as_ref().and_then(|slot| slot.get::<Vec<ColumnInfo>>()) {
        return Ok(columns);
    }
    let columns = Arc::new(crate::column_convert::convert_column_infos(source.fields()?));
    if let Some(slot) = slot {
        slot.set(Arc::clone(&columns));
    }
    Ok(columns)
}

/// Go `writeColumnInfo`: the number of columns and each one's description.
pub(crate) fn write_column_info<E>(
    columns: &[ColumnInfo],
    encoder: &ResultEncoder,
    payload: &mut Vec<u8>,
    mut write_payload: impl FnMut(&[u8]) -> Result<(), E>,
) -> Result<(), E> {
    payload.clear();
    append_length_encoded_int(payload, columns.len() as u64);
    write_payload(payload)?;
    for column in columns {
        payload.clear();
        column.dump(payload, encoder);
        write_payload(payload)?;
    }
    Ok(())
}

/// Go `writeEOF`.
fn write_eof(
    sink: &mut impl ResultSetSink,
    options: &ResultSetOptions,
    payload: &mut Vec<u8>,
) -> Result<(), MysqlError> {
    payload.clear();
    append_eof_packet(payload, options);
    sink.write_payload(payload)
}

/// Writes a result's rows, in one protocol, as packet payloads.
pub(crate) struct RowDumper {
    columns: Arc<Vec<ColumnInfo>>,
    encoder: ResultEncoder,
    binary: bool,
    /// The binary rows are BIGINTs only, and wide enough to write in bulk.
    bigints: bool,
}

impl RowDumper {
    pub(crate) fn new(
        columns: Arc<Vec<ColumnInfo>>,
        encoder: ResultEncoder,
        binary: bool,
    ) -> Self {
        let bigints = columns.len() >= 16
            && columns
                .iter()
                .all(|column| column.type_code == tidb_format_textrow::TYPE_LONGLONG);
        Self {
            columns,
            encoder,
            binary,
            bigints,
        }
    }

    /// Replaces `payload` with the packet of `row`.
    pub(crate) fn dump(&mut self, row: Row<'_>, payload: &mut Vec<u8>) -> Result<(), MysqlError> {
        payload.clear();
        if !self.binary {
            dump_text_row(payload, &self.columns, row, &mut self.encoder)
        } else if self.bigints {
            dump_binary_bigint_row(payload, row);
            Ok(())
        } else {
            dump_binary_row(payload, &self.columns, row, &mut self.encoder)
        }
    }
}

/// Go `WriteSQLRespDuration`: the time spent describing, encoding and writing
/// the result, without the statement's `Next` and `Finish`.
#[derive(Default)]
struct WriteTimer {
    total: Duration,
    start: Option<Instant>,
}

impl WriteTimer {
    /// Go `beginWriteSQLRespDuration`.
    fn begin(&mut self) {
        self.start = Some(Instant::now());
    }

    /// Go `finishWriteSQLRespDuration`.
    fn finish(&mut self) {
        if let Some(start) = self.start.take() {
            self.total += start.elapsed();
        }
    }
}

/// Go `cc.alloc.AllocWithLen(4, 1024)`: the packet buffer a connection's
/// thread keeps between results, unless a wide row grew it.
pub(crate) fn with_payload_buffer<R>(write: impl FnOnce(&mut Vec<u8>) -> R) -> R {
    const KEPT_CAPACITY: usize = 64 * 1024;
    thread_local! {
        static PAYLOAD: Cell<Vec<u8>> = const { Cell::new(Vec::new()) };
    }
    let mut payload = PAYLOAD.take();
    payload.clear();
    payload.reserve(1024);
    let result = write(&mut payload);
    if payload.capacity() <= KEPT_CAPACITY {
        PAYLOAD.set(payload);
    }
    result
}

/// Go `writeResultSet`/`writeEOF`'s status word and OK fields: the statement's
/// live session bits and counters over the command-owned flags (more results,
/// cursor) the options already carry.
fn apply_statement_status(status: &StatementStatus<'_>, options: &mut ResultSetOptions) {
    const SESSION_BITS: u16 = tidb_variable::wire_status::SERVER_STATUS_IN_TRANS
        | tidb_variable::wire_status::SERVER_STATUS_AUTOCOMMIT
        | tidb_variable::wire_status::SERVER_STATUS_NO_BACKSLASH_ESCAPED;
    options.status_flags = (options.status_flags & !SESSION_BITS) | status.status.bits();
    options.warnings = status.warnings;
    options.affected_rows = status.affected_rows;
    options.last_insert_id = status.last_insert_id;
    options.info.clear();
    options.info.extend_from_slice(status.info);
}
