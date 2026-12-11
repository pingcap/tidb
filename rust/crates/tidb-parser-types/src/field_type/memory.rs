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

//! Source storage-width and allocation accounting for [`FieldType`].

use super::{FieldType, FieldTypeCode, VAR_STORAGE_LEN};
use tidb_goruntime::GoString;

impl FieldType {
    /// Returns the source storage-width estimate.
    pub fn storage_length(&self) -> i64 {
        match self.code() {
            FieldTypeCode::Tiny
            | FieldTypeCode::Short
            | FieldTypeCode::Int24
            | FieldTypeCode::Long
            | FieldTypeCode::LongLong
            | FieldTypeCode::Double
            | FieldTypeCode::Float
            | FieldTypeCode::Year
            | FieldTypeCode::Duration
            | FieldTypeCode::Date
            | FieldTypeCode::Datetime
            | FieldTypeCode::Timestamp
            | FieldTypeCode::Enum
            | FieldTypeCode::Set
            | FieldTypeCode::Bit => 8,
            FieldTypeCode::NewDecimal => {
                const DIGITS_TO_BYTES: [i64; 10] = [0, 1, 1, 2, 2, 3, 3, 4, 4, 4];
                let integer = self.flen - self.decimal;
                integer / 9 * 4
                    + DIGITS_TO_BYTES[(integer % 9) as usize]
                    + self.decimal / 9 * 4
                    + DIGITS_TO_BYTES[(self.decimal % 9) as usize]
            }
            _ => VAR_STORAGE_LEN,
        }
    }

    /// Mirrors Go `FieldType.MemoryUsage` on supported 64-bit targets.
    pub fn memory_usage(&self) -> usize {
        const GO_EMPTY_FIELD_TYPE_SIZE: usize = 120;
        let base = GO_EMPTY_FIELD_TYPE_SIZE
            + self.charset_name.len()
            + self.collation_name.len()
            + self.elems.capacity() * 16
            + self.elems_is_binary_literal.capacity() * std::mem::size_of::<bool>();
        if self.elems.is_empty() {
            return base;
        }
        base + self.elems.with_visible(|elems| {
            // Null-filled slots contribute zero. Skip an empty prefix before
            // summing independent lanes on long member lists.
            let elems = if elems.len() >= 8 && elems[0].is_empty() {
                let start = elems
                    .iter()
                    .position(|s| !s.is_empty())
                    .unwrap_or(elems.len());
                &elems[start..]
            } else {
                elems
            };
            let (blocks, tail) = elems.as_chunks::<8>();
            let mut sums = [0; 8];
            for block in blocks {
                for i in 0..8 {
                    sums[i] += block[i].len();
                }
            }
            sums.iter().sum::<usize>() + tail.iter().map(GoString::len).sum::<usize>()
        })
    }
}
