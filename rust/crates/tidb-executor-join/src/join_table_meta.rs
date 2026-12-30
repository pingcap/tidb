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

//! Go `pkg/executor/join/join_table_meta.go`: how a version 2 hash join lays
//! out its build rows.

use std::collections::BTreeSet;

use tidb_chunk::column::{get_fixed_len, VAR_ELEM_LEN};
use tidb_codec::SerializeMode;
use tidb_datatype::{FieldType, FieldTypeCode, FieldTypeFlags, RuntimeCollator};
use tidb_serialization::{FLOAT64_LEN, UINT64_LEN};

use crate::join_row_table::{SIZE_OF_ELEMENT_SIZE, SIZE_OF_NEXT_PTR, USED_FLAG_MASK};

/// Physical key representation selected for a join table.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum KeyMode {
    /// One compatible integer key can be used directly.
    OneInt64,
    /// All serialized key components have fixed widths.
    FixedSerializedKey,
    /// At least one key component has variable width.
    VariableSerializedKey,
}

/// Go `joinTableMeta`.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct JoinTableMeta {
    /// Whether all saved build columns have a fixed width.
    pub is_fixed_length: bool,
    /// The row length if the row is fixed length, else zero.
    pub row_length: usize,
    /// Whether the serialized join keys have a fixed width.
    pub is_join_keys_fixed_length: bool,
    /// The serialized join keys' width if it is fixed, else `-1`.
    pub join_keys_length: isize,
    /// Whether the join keys are stored inside the row data: every key can
    /// be, and no key column repeats.
    pub is_join_keys_inlined: bool,
    /// Bytes of the null map: a bit per saved column, and the used flag of a
    /// right semi/outer join.
    pub null_map_length: usize,
    /// Build columns in the order the row saves them.
    pub row_columns_order: Vec<usize>,
    /// Width of each saved column, `None` for a variable one; the order is
    /// that of `row_columns_order`.
    pub columns_size: Vec<Option<usize>>,
    /// Serialize mode of each key.
    pub serialize_modes: Vec<SerializeMode>,
    /// How many leading saved columns evaluate the other condition.
    pub column_count_needed_for_other_condition: usize,
    /// Columns of the build side's chunk.
    pub total_column_number: usize,
    /// Null-map bit of the first saved column: `1` after a used flag, else `0`.
    pub col_offset_in_null_map: usize,
    /// How the key is stored.
    pub key_mode: KeyMode,
    /// Where the row data starts, `None` after a variable-length key that is
    /// not inlined.
    pub row_data_offset: Option<usize>,
    /// The key of a row kept without a valid one.
    pub fake_key_byte: Vec<u8>,
}

impl JoinTableMeta {
    /// Reads the 4-byte serialized-key length prefix.
    #[must_use]
    pub fn get_serialized_key_length(&self, row: &[u8]) -> u32 {
        let start = SIZE_OF_NEXT_PTR + self.null_map_length;
        let mut bytes = [0_u8; SIZE_OF_ELEMENT_SIZE];
        bytes.copy_from_slice(&row[start..start + SIZE_OF_ELEMENT_SIZE]);
        u32::from_le_bytes(bytes)
    }

    /// Reports whether a null-map byte can be read without atomic access.
    #[must_use]
    pub const fn is_read_null_map_thread_safe(&self, column_index: usize) -> bool {
        !(self.col_offset_in_null_map == 1 && column_index < 31)
    }

    /// Returns the key bytes of a row, as the source's `getKeyBytes` does.
    #[must_use]
    pub fn get_key_bytes<'a>(&self, row: &'a [u8]) -> &'a [u8] {
        let start = SIZE_OF_NEXT_PTR + self.null_map_length;
        match self.key_mode {
            KeyMode::OneInt64 => &row[start..start + UINT64_LEN],
            KeyMode::FixedSerializedKey => &row[start..start + self.join_keys_length as usize],
            KeyMode::VariableSerializedKey => {
                let length = self.get_serialized_key_length(row) as usize;
                let data = start + SIZE_OF_ELEMENT_SIZE;
                &row[data..data + length]
            }
        }
    }

    /// Go `advanceToRowData`: where the row data of `row` starts.
    #[must_use]
    pub fn advance_to_row_data(&self, row: &[u8]) -> usize {
        self.row_data_offset.unwrap_or_else(|| {
            SIZE_OF_NEXT_PTR
                + self.null_map_length
                + SIZE_OF_ELEMENT_SIZE
                + self.get_serialized_key_length(row) as usize
        })
    }

    /// Reports whether the given build column is null in this row.
    #[must_use]
    pub fn is_column_null(&self, row: &[u8], column_index: usize) -> bool {
        let bit = column_index + self.col_offset_in_null_map;
        row[SIZE_OF_NEXT_PTR + bit / 8] & (1_u8 << (7 - bit % 8)) != 0
    }

    /// Go `isCurrentRowUsed`.
    #[must_use]
    pub fn is_current_row_used(&self, row: &[u8]) -> bool {
        let mut bytes = [0_u8; 4];
        bytes.copy_from_slice(&row[SIZE_OF_NEXT_PTR..SIZE_OF_NEXT_PTR + 4]);
        u32::from_ne_bytes(bytes) & USED_FLAG_MASK != 0
    }
}

/// Go `keyProp`.
struct KeyProp {
    can_be_inlined: bool,
    key_length: Option<usize>,
    is_key_integer: bool,
    is_key_unsigned: bool,
}

fn fixed_len(field: &FieldType) -> Option<usize> {
    match get_fixed_len(field) {
        VAR_ELEM_LEN => None,
        length => Some(length as usize),
    }
}

/// Go `getKeyProp`.
fn get_key_prop(field: &FieldType) -> KeyProp {
    use FieldTypeCode::*;
    let unsigned = |flag| field.flags() & flag != 0;
    let (can_be_inlined, key_length, is_key_integer, is_key_unsigned) = match field.code() {
        Tiny | Short | Int24 | Long | LongLong => {
            (true, fixed_len(field), true, unsigned(FieldTypeFlags::UNSIGNED))
        }
        Year => (true, fixed_len(field), true, true),
        Duration => (true, fixed_len(field), true, false),
        Varchar | VarString | String | Blob | TinyBlob | MediumBlob | LongBlob => {
            (field.runtime_collator().can_use_raw_mem_as_key(), None, false, false)
        }
        Date | Datetime | Timestamp | Bit => (false, Some(UINT64_LEN), true, true),
        // A float's serialized key is a double.
        Float => (false, Some(FLOAT64_LEN), false, false),
        // A decimal has a fixed length, but its key has not.
        NewDecimal => (false, None, false, false),
        Enum if unsigned(FieldTypeFlags::ENUM_SET_AS_INT) => (false, Some(UINT64_LEN), true, true),
        _ => (false, fixed_len(field), false, false),
    };
    KeyProp { can_be_inlined, key_length, is_key_integer, is_key_unsigned }
}

/// Go `newTableMeta`.
///
/// `output_columns` of `None` saves every build column; `need_used_flag` is
/// an outer or semi join's that builds on its outer side.
///
/// # Panics
/// As Go, when an integer build key meets a probe key that is none.
#[must_use]
pub fn new_table_meta(
    build_key_index: &[usize],
    build_types: &[FieldType],
    build_key_types: &[FieldType],
    probe_key_types: &[FieldType],
    columns_used_by_other_condition: Option<&[usize]>,
    output_columns: Option<&[usize]>,
    need_used_flag: bool,
) -> JoinTableMeta {
    let mut meta = JoinTableMeta {
        is_fixed_length: true,
        row_length: 0,
        is_join_keys_fixed_length: true,
        join_keys_length: 0,
        is_join_keys_inlined: true,
        null_map_length: 0,
        row_columns_order: Vec::with_capacity(build_types.len()),
        columns_size: Vec::with_capacity(build_types.len()),
        serialize_modes: Vec::with_capacity(build_key_index.len()),
        column_count_needed_for_other_condition: 0,
        total_column_number: build_types.len(),
        col_offset_in_null_map: usize::from(need_used_flag),
        key_mode: KeyMode::VariableSerializedKey,
        row_data_offset: None,
        fake_key_byte: Vec::new(),
    };
    setup_join_keys(&mut meta, build_key_index, build_key_types, probe_key_types);
    setup_column_order(
        &mut meta,
        build_key_index,
        build_types,
        columns_used_by_other_condition.unwrap_or_default(),
        output_columns,
    );
    let row_length: Option<usize> = meta.columns_size.iter().copied().sum();
    meta.is_fixed_length = row_length.is_some();
    meta.row_length = row_length.unwrap_or(0);

    let saved_column_num = meta.row_columns_order.len();
    meta.null_map_length = if need_used_flag {
        // The probe stage reads and writes the used flag atomically inside
        // the null map, whose length is then a multiple of a u32's.
        (saved_column_num + 1).div_ceil(32) * 4
    } else {
        saved_column_num.div_ceil(8)
    };
    let key_offset = SIZE_OF_NEXT_PTR + meta.null_map_length;
    meta.row_data_offset = match (meta.is_join_keys_inlined, meta.is_join_keys_fixed_length) {
        (true, true) => Some(key_offset),
        (true, false) => Some(key_offset + SIZE_OF_ELEMENT_SIZE),
        (false, true) => {
            meta.fake_key_byte = vec![0; meta.join_keys_length as usize];
            Some(key_offset + meta.join_keys_length as usize)
        }
        (false, false) => None,
    };
    meta
}

/// Go `setupJoinKeys`.
fn setup_join_keys(
    meta: &mut JoinTableMeta,
    build_key_index: &[usize],
    build_key_types: &[FieldType],
    probe_key_types: &[FieldType],
) {
    let mut is_all_key_integer = true;
    let mut var_length_key_number = 0;
    for (build, probe) in build_key_types.iter().zip(probe_key_types) {
        let prop = get_key_prop(build);
        if let Some(length) = prop.key_length {
            meta.join_keys_length += length as isize;
        } else {
            meta.is_join_keys_fixed_length = false;
            var_length_key_number += 1;
        }
        meta.is_join_keys_inlined &= prop.can_be_inlined;
        is_all_key_integer &= prop.is_key_integer;
        meta.serialize_modes.push(if prop.is_key_integer {
            let probe = get_key_prop(probe);
            assert!(
                probe.is_key_integer,
                "build key is integer but probe key is not integer, should not happen"
            );
            if prop.is_key_unsigned == probe.is_key_unsigned {
                SerializeMode::Normal
            } else {
                // Mixed signed and unsigned integers need a sign flag.
                meta.is_join_keys_inlined = false;
                if meta.is_join_keys_fixed_length {
                    meta.join_keys_length += 1;
                }
                SerializeMode::NeedSignFlag
            }
        } else if prop.key_length.is_none() {
            // Without the length, [a, aa] and [aa, a] are the same key.
            SerializeMode::KeepVarColumnLength
        } else {
            SerializeMode::Normal
        });
    }
    if !meta.is_join_keys_fixed_length {
        meta.join_keys_length = -1;
    }
    if build_key_index.iter().collect::<BTreeSet<_>>().len() != build_key_index.len() {
        meta.is_join_keys_inlined = false;
    }
    if !meta.is_join_keys_inlined && var_length_key_number == 1 {
        // The only variable-length key needs no length.
        for mode in &mut meta.serialize_modes {
            if *mode == SerializeMode::KeepVarColumnLength {
                *mode = SerializeMode::Normal;
            }
        }
    }
    meta.key_mode = if is_all_key_integer && meta.serialize_modes == [SerializeMode::Normal] {
        KeyMode::OneInt64
    } else if meta.is_join_keys_fixed_length {
        KeyMode::FixedSerializedKey
    } else {
        KeyMode::VariableSerializedKey
    };
}

/// Go `setupColumnOrder`: inlined keys first, then the other condition's
/// columns, then the output's.
fn setup_column_order(
    meta: &mut JoinTableMeta,
    build_key_index: &[usize],
    build_types: &[FieldType],
    columns_used_by_other_condition: &[usize],
    output_columns: Option<&[usize]>,
) {
    let mut used = vec![false; build_types.len()];
    let mut update_column_order = |meta: &mut JoinTableMeta, index: usize| {
        if !std::mem::replace(&mut used[index], true) {
            meta.row_columns_order.push(index);
            meta.columns_size.push(fixed_len(&build_types[index]));
        }
    };
    if meta.is_join_keys_inlined {
        for &index in build_key_index {
            update_column_order(meta, index);
        }
    }
    if !columns_used_by_other_condition.is_empty() {
        for &index in columns_used_by_other_condition {
            update_column_order(meta, index);
        }
        meta.column_count_needed_for_other_condition = meta.row_columns_order.len();
    }
    match output_columns {
        Some(output) => output.iter().for_each(|&index| update_column_order(meta, index)),
        None => (0..build_types.len()).for_each(|index| update_column_order(meta, index)),
    }
}
