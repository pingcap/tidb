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

//! Rows of a fake result set.

use tidb_terror::MysqlError;
use tidb_server::ResultSetSource;
use tidb_executor::adapter::{ResultFieldMetadata, ResultFieldTypeMetadata};
use std::sync::LazyLock;

use tidb_chunk::chunk::Chunk;
use tidb_datatype::{Datum, FieldType, FieldTypeCode};

/// The types of one BIGINT column.
pub(crate) fn bigint() -> &'static [FieldType] {
    static BIGINT: LazyLock<[FieldType; 1]> =
        LazyLock::new(|| [FieldType::new(FieldTypeCode::LongLong)]);
    &*BIGINT
}

/// Answers `next_chunk` with `rows`.
pub(crate) fn fill(chunk: &mut Chunk, rows: impl IntoIterator<Item = Vec<Datum>>) {
    chunk.reset();
    for row in rows {
        for (column, value) in row.iter().enumerate() {
            chunk.append_datum(column, value);
        }
    }
}

/// The metadata of `rows.id`, a BIGINT key of `schema`.
pub(crate) fn id_field(schema: &str) -> Vec<ResultFieldMetadata> {
    vec![ResultFieldMetadata {
        schema: schema.into(),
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
    }]
}

/// The rows of `schema.rows`.
pub(crate) struct Rows {
    pub(crate) schema: &'static str,
    pub(crate) ids: Vec<i64>,
}

impl ResultSetSource for Rows {
    fn new_chunk(&self) -> Chunk {
        Chunk::new(self.field_types(), 8, 8)
    }

    fn field_types(&self) -> &[FieldType] {
        bigint()
    }

    fn next_chunk(&mut self, chunk: &mut Chunk) -> Result<(), MysqlError> {
        fill(chunk, self.ids.drain(..).map(|id| vec![Datum::Int(id)]));
        Ok(())
    }

    fn fields(&mut self) -> Result<Vec<ResultFieldMetadata>, MysqlError> {
        Ok(id_field(self.schema))
    }

    fn finish(&mut self) -> Result<(), MysqlError> {
        Ok(())
    }

    fn close(&mut self) -> Result<(), MysqlError> {
        Ok(())
    }
}
