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
