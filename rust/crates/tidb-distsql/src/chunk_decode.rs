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

//! The rows of a `TypeDefault` response chunk.

use tidb_codec::{decode_one_typed_in_timezone, CodecError};
use tidb_datatype::{Datum, FieldType, SessionTimeZone};

/// Go `selectResult.readFromDefault`'s decoding, by rows: `rows_data` holds
/// one encoded value per field, row after row.
///
/// # Errors
///
/// A value no field of `field_types` decodes.
pub fn decode_default_rows(
    rows_data: &[u8],
    field_types: &[FieldType],
    time_zone: &SessionTimeZone,
) -> Result<Vec<Vec<Datum>>, CodecError> {
    if field_types.is_empty() && !rows_data.is_empty() {
        return Err(CodecError::InvalidEncoding("nonempty default chunk has no fields"));
    }
    let mut input = rows_data;
    let mut rows = Vec::new();
    while !input.is_empty() {
        let mut row = Vec::with_capacity(field_types.len());
        for field_type in field_types {
            let (remain, value) = decode_one_typed_in_timezone(input, field_type, Some(time_zone))?;
            input = remain;
            row.push(value);
        }
        rows.push(row);
    }
    Ok(rows)
}
