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

//! Server-facing result-set source contracts.

use tidb_chunk::chunk::Chunk;
use tidb_datatype::{Datum, FieldType};
use tidb_executor::adapter::ResultFieldMetadata;

/// The type-erased slot a cached plan keeps its result's wire column
/// descriptions in ([`ResultSetSource::column_infos`]).
pub use tidb_planner_core_operator_physicalop::ExecMemo as ColumnInfoSlot;

/// Statement values read at the metadata/terminal boundary, not before Next.
#[derive(Clone)]
pub struct StatementStatus<'a> {
    /// Warnings produced so far, including during Next/Finish.
    pub warnings: u16,
    /// Current transaction/autocommit state.
    pub status: tidb_variable::wire_status::WireStatus,
    /// Affected-row count for an OK-as-EOF packet.
    pub affected_rows: u64,
    /// Statement's insert identifier.
    pub last_insert_id: u64,
    /// Statement informational text.
    pub info: std::borrow::Cow<'a, [u8]>,
}

impl<'a> StatementStatus<'a> {
    /// What the statement has left in `session` so far.
    pub fn of(session: &'a crate::Session) -> Self {
        Self {
            warnings: session.wire_warning_count(),
            status: crate::domain::wire_status::session_status(session),
            affected_rows: session.affected_rows(),
            last_insert_id: session.statement_insert_id(),
            info: session.statement_message().as_bytes().into(),
        }
    }

    /// A status with no statement values.
    pub const fn new(warnings: u16, status: tidb_variable::wire_status::WireStatus) -> Self {
        Self { warnings, status, affected_rows: 0, last_insert_id: 0, info: std::borrow::Cow::Borrowed(&[]) }
    }

    /// The status on its own.
    pub fn into_owned(self) -> StatementStatus<'static> {
        StatementStatus { info: self.info.into_owned().into(), ..self }
    }

    /// The status read from `self`.
    pub fn as_ref(&self) -> StatementStatus<'_> {
        StatementStatus { info: std::borrow::Cow::Borrowed(&self.info), ..*self }
    }
}

/// Go `ResultSet.TryDetach`'s `(ResultSet, bool, error)` (`pkg/server/
/// internal/resultset`, through `sqlexec.DetachableRecordSet`).
pub enum TryDetach {
    /// `(_, false, nil)`: not suitable for detaching; the original source is
    /// still usable.
    NotDetached,
    /// `(rs, true, nil)`: a source that no longer depends on the session.
    Detached(Box<dyn ResultSetSource>),
    /// An error while detaching: the original source and the session are
    /// left dirty and must not be used.
    Failed(tidb_terror::MysqlError),
}

/// Lazy source consumed by the connection result-set writer.
pub trait ResultSetSource {
    /// Live statement state when execution belongs to this source.
    fn statement_status(&self) -> Option<StatementStatus<'_>> {
        None
    }

    /// Go `ResultSet.NewChunk(nil)`: a chunk of the result's shape.
    fn new_chunk(&self) -> Chunk;

    /// The chunk the connection writes the result through (Go
    /// `writeChunks`' `rs.NewChunk(sessVars.GetChunkAllocator())`).
    fn new_write_chunk(&mut self) -> Chunk {
        self.new_chunk()
    }

    /// Go `ResultSet.Next`: fills `chunk` with the next rows; none are left
    /// when it comes back empty.
    fn next_chunk(&mut self, chunk: &mut Chunk) -> Result<(), tidb_terror::MysqlError>;

    /// Types of the chunk's cells.
    fn field_types(&self) -> &[FieldType];

    /// The next rows as datums, `max_rows` of them when the executor can
    /// bound its batch.
    fn next_batch(&mut self, max_rows: usize) -> Result<Vec<Vec<Datum>>, tidb_terror::MysqlError> {
        let mut chunk = self.new_chunk();
        chunk.set_required_rows(max_rows as isize, max_rows);
        self.next_chunk(&mut chunk)?;
        Ok((0..chunk.num_rows())
            .map(|index| chunk.get_row(index).get_datum_row(self.field_types()))
            .collect())
    }

    /// Go `RecordSet.Fields()`: the result fields, read after the first pull
    /// has established a dynamic schema.
    fn fields(&mut self) -> Result<Vec<ResultFieldMetadata>, tidb_terror::MysqlError>;

    /// Go `tidbResultSet.preparedStmt.PointGet.ColumnInfos`: the slot where
    /// the connection keeps a cached prepared plan's column descriptions,
    /// `None` for any other result.
    fn column_infos(&self) -> Option<std::sync::Arc<ColumnInfoSlot>> {
        None
    }

    /// Finishes statement execution once rows are drained.
    fn finish(&mut self) -> Result<(), tidb_terror::MysqlError>;

    /// Releases the record-set resource, finishing it first when needed.
    fn close(&mut self) -> Result<(), tidb_terror::MysqlError>;

    /// Go `StmtExecDetails.WriteSQLRespDuration += ...`: hands the
    /// statement the time the connection spent writing its result. Sources
    /// with no statement of their own ignore it.
    fn add_write_sql_resp_duration(&mut self, _duration: std::time::Duration) {}


    /// Go `tidbResultSet.TryDetach`: a source whose record set is not a
    /// `sqlexec.DetachableRecordSet` answers `(nil, false, nil)`.
    fn try_detach(&mut self) -> TryDetach {
        TryDetach::NotDetached
    }
}
