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

//! The reference the tests compare `JoinKeyColumns` with. Each test binary
//! that includes this file imports `tidb-codec`'s names beside it.

use super::{encode_hash_datum, CodecError, SerializeMode, INT_FLAG, UINT_FLAG};
use tidb_datatype::{Datum, FieldType, FieldTypeCode, FieldTypeFlags};

/// Go `SerializeKeys` row by row: what the columnar encoder must agree with.
pub fn serialize_keys(
    rows: &[Vec<Datum>],
    column_indices: &[usize],
    field_types: &[FieldType],
    modes: &[SerializeMode],
    selection: Option<&[bool]>,
) -> Result<(Vec<Vec<u8>>, Vec<bool>), CodecError> {
    if column_indices.len() != field_types.len() || modes.len() != field_types.len() {
        return Err(CodecError::InvalidEncoding(
            "serialize column count mismatch",
        ));
    }
    if selection.is_some_and(|selection| selection.len() != rows.len()) {
        return Err(CodecError::InvalidEncoding("selection length mismatch"));
    }
    let mut keys = vec![Vec::new(); rows.len()];
    let mut nulls = vec![false; rows.len()];
    for (row_index, row) in rows.iter().enumerate() {
        if selection.is_some_and(|selection| !selection[row_index]) {
            continue;
        }
        for ((&column_index, field_type), mode) in column_indices.iter().zip(field_types).zip(modes)
        {
            let value = row
                .get(column_index)
                .ok_or(CodecError::InvalidEncoding("serialize column index"))?;
            if value.is_null() {
                nulls[row_index] = true;
                keys[row_index].clear();
                break;
            }
            // Go serializes nothing for a cell of a `TypeNull` column.
            if field_type.code() == FieldTypeCode::Null {
                continue;
            }
            let (_, bytes) = encode_hash_datum(value, field_type)?;
            match (field_type.code(), mode) {
                (
                    FieldTypeCode::Tiny
                    | FieldTypeCode::Short
                    | FieldTypeCode::Int24
                    | FieldTypeCode::Long
                    | FieldTypeCode::LongLong
                    | FieldTypeCode::Year
                    | FieldTypeCode::Bit,
                    SerializeMode::NeedSignFlag,
                ) => keys[row_index].push(match value {
                    Datum::Int(value)
                        if !field_type.has_flag(FieldTypeFlags::UNSIGNED) && *value < 0 =>
                    {
                        INT_FLAG
                    }
                    _ => UINT_FLAG,
                }),
                (FieldTypeCode::Enum, SerializeMode::NeedSignFlag)
                    if field_type.has_flag(FieldTypeFlags::ENUM_SET_AS_INT) =>
                {
                    keys[row_index].push(UINT_FLAG)
                }
                (FieldTypeCode::NewDecimal, SerializeMode::KeepVarColumnLength) => {
                    let size = u8::try_from(bytes.len())
                        .map_err(|_| CodecError::InvalidEncoding("decimal hash key too long"))?;
                    keys[row_index].push(size);
                }
                (
                    FieldTypeCode::String
                    | FieldTypeCode::Varchar
                    | FieldTypeCode::VarString
                    | FieldTypeCode::Blob
                    | FieldTypeCode::TinyBlob
                    | FieldTypeCode::MediumBlob
                    | FieldTypeCode::LongBlob
                    | FieldTypeCode::Set
                    | FieldTypeCode::Json,
                    SerializeMode::KeepVarColumnLength,
                ) => keys[row_index].extend_from_slice(&(bytes.len() as u32).to_le_bytes()),
                (FieldTypeCode::Enum, SerializeMode::KeepVarColumnLength)
                    if !field_type.has_flag(FieldTypeFlags::ENUM_SET_AS_INT) =>
                {
                    keys[row_index].extend_from_slice(&(bytes.len() as u32).to_le_bytes())
                }
                _ => {}
            }
            keys[row_index].extend_from_slice(&bytes);
        }
    }
    Ok((keys, nulls))
}
