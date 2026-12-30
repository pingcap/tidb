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

//! Source-backed tests for hash-join row metadata decisions.

use tidb_charset::Collation;
use tidb_codec::SerializeMode;
use tidb_datatype::{FieldType, FieldTypeCode, FieldTypeFlags};
use tidb_executor_join::join_table_meta::{new_table_meta, KeyMode};

macro_rules! types {
    ($($name:ident: $field:expr,)*) => {
        $(fn $name() -> FieldType { $field })*
    };
}

// Go's `types.NewFieldType` locals of `join_table_meta_test.go`.
types! {
    null_tp: FieldType::new(FieldTypeCode::Null),
    tiny_tp: FieldType::new(FieldTypeCode::Tiny),
    int_tp: FieldType::new(FieldTypeCode::LongLong),
    uint_tp: int_tp().with_flags(FieldTypeFlags::UNSIGNED),
    year_tp: FieldType::new(FieldTypeCode::Year),
    duration_tp: FieldType::new(FieldTypeCode::Duration),
    date_tp: FieldType::new(FieldTypeCode::Datetime),
    float_tp: FieldType::new(FieldTypeCode::Float),
    double_tp: FieldType::new(FieldTypeCode::Double),
    binary_string_tp: FieldType::new(FieldTypeCode::Blob).with_collation(Collation::Binary),
    string_tp: FieldType::new(FieldTypeCode::VarString).with_collation(Collation::Utf8Mb4GeneralCi),
    decimal_tp: FieldType::new(FieldTypeCode::NewDecimal),
    enum_with_int_flag: enum_tp().with_flags(FieldTypeFlags::ENUM_SET_AS_INT),
    enum_tp: FieldType::new(FieldTypeCode::Enum),
    set_tp: FieldType::new(FieldTypeCode::Set),
    json_tp: FieldType::new(FieldTypeCode::Json),
    bit_tp: FieldType::new(FieldTypeCode::Bit),
}

#[test]
fn test_join_table_meta_key_mode_source() {
    // Source: pkg/executor/join/join_table_meta_test.go:27-87 (TestJoinTableMetaKeyMode).
    let cases = [
        (
            vec![0],
            vec![null_tp()],
            vec![null_tp()],
            vec![binary_string_tp()],
            KeyMode::VariableSerializedKey,
        ),
        (
            vec![0],
            vec![int_tp()],
            vec![int_tp()],
            vec![int_tp()],
            KeyMode::OneInt64,
        ),
        (
            vec![0],
            vec![year_tp()],
            vec![year_tp()],
            vec![year_tp()],
            KeyMode::OneInt64,
        ),
        (
            vec![0],
            vec![duration_tp()],
            vec![duration_tp()],
            vec![duration_tp()],
            KeyMode::OneInt64,
        ),
        (
            vec![0],
            vec![bit_tp()],
            vec![bit_tp()],
            vec![bit_tp()],
            KeyMode::OneInt64,
        ),
        (
            vec![0],
            vec![date_tp()],
            vec![date_tp()],
            vec![date_tp()],
            KeyMode::OneInt64,
        ),
        (
            vec![0],
            vec![enum_with_int_flag()],
            vec![enum_with_int_flag()],
            vec![enum_with_int_flag()],
            KeyMode::OneInt64,
        ),
        (
            vec![0],
            vec![int_tp()],
            vec![int_tp()],
            vec![uint_tp()],
            KeyMode::FixedSerializedKey,
        ),
        (
            vec![0],
            vec![uint_tp()],
            vec![uint_tp()],
            vec![int_tp()],
            KeyMode::FixedSerializedKey,
        ),
        (
            vec![0],
            vec![float_tp()],
            vec![float_tp()],
            vec![float_tp()],
            KeyMode::FixedSerializedKey,
        ),
        (
            vec![0, 1],
            vec![date_tp(), int_tp()],
            vec![date_tp(), int_tp()],
            vec![date_tp(), int_tp()],
            KeyMode::FixedSerializedKey,
        ),
        (
            vec![0],
            vec![decimal_tp()],
            vec![decimal_tp()],
            vec![decimal_tp()],
            KeyMode::VariableSerializedKey,
        ),
        (
            vec![0],
            vec![string_tp()],
            vec![string_tp()],
            vec![string_tp()],
            KeyMode::VariableSerializedKey,
        ),
        (
            vec![0],
            vec![enum_tp()],
            vec![enum_tp()],
            vec![enum_tp()],
            KeyMode::VariableSerializedKey,
        ),
        (
            vec![0],
            vec![set_tp()],
            vec![set_tp()],
            vec![set_tp()],
            KeyMode::VariableSerializedKey,
        ),
        (
            vec![0],
            vec![json_tp()],
            vec![json_tp()],
            vec![json_tp()],
            KeyMode::VariableSerializedKey,
        ),
        (
            vec![0, 1],
            vec![int_tp(), string_tp()],
            vec![int_tp(), string_tp()],
            vec![int_tp(), string_tp()],
            KeyMode::VariableSerializedKey,
        ),
    ];
    for (keys, build, build_keys, probe_keys, expected) in cases {
        assert_eq!(
            new_table_meta(
                &keys,
                &build,
                &build_keys,
                &probe_keys,
                None,
                Some(&[]),
                false
            )
            .key_mode,
            expected
        );
    }
}

#[test]
fn test_join_table_meta_key_inlined_and_fixed_source() {
    // Source: pkg/executor/join/join_table_meta_test.go:89-159 (TestJoinTableMetaKeyInlinedAndFixed).
    let cases = [
        (null_tp(), false, false, -1),
        (tiny_tp(), true, true, 8),
        (int_tp(), true, true, 8),
        (uint_tp(), true, true, 8),
        (year_tp(), true, true, 8),
        (duration_tp(), true, true, 8),
        (binary_string_tp(), true, false, -1),
        (bit_tp(), false, true, 8),
        (date_tp(), false, true, 8),
        (enum_with_int_flag(), false, true, 8),
        (float_tp(), false, true, 8),
        (double_tp(), false, true, 8),
        (decimal_tp(), false, false, -1),
        (enum_tp(), false, false, -1),
        (set_tp(), false, false, -1),
        (string_tp(), false, false, -1),
        (json_tp(), false, false, -1),
    ];
    for (field, inlined, fixed, length) in cases {
        let field = [field];
        let result = new_table_meta(&[0], &field, &field, &field, None, Some(&[]), false);
        assert_eq!(result.is_join_keys_inlined, inlined);
        assert_eq!(result.is_join_keys_fixed_length, fixed);
        assert_eq!(result.join_keys_length, length);
    }
    let mixed = new_table_meta(
        &[0],
        &[int_tp()],
        &[int_tp()],
        &[uint_tp()],
        None,
        Some(&[]),
        false,
    );
    assert!(!mixed.is_join_keys_inlined);
    assert_eq!(mixed.join_keys_length, 9);
}

#[test]
fn test_read_null_map_thread_safe_source() {
    // Source: pkg/executor/join/join_table_meta_test.go:161-173 (TestReadNullMapThreadSafe).
    let with_flag = new_table_meta(
        &[0],
        &[int_tp()],
        &[int_tp()],
        &[int_tp()],
        None,
        Some(&[]),
        true,
    );
    for index in 0..100 {
        assert_eq!(with_flag.is_read_null_map_thread_safe(index), index >= 31);
    }
    let without_flag = new_table_meta(
        &[0],
        &[int_tp()],
        &[int_tp()],
        &[int_tp()],
        None,
        Some(&[]),
        false,
    );
    for index in 0..100 {
        assert!(without_flag.is_read_null_map_thread_safe(index));
    }
}

#[test]
fn test_join_table_meta_serialized_mode_source() {
    // Source: pkg/executor/join/join_table_meta_test.go:175-225 (TestJoinTableMetaSerializedMode).
    let cases = [
        (
            vec![decimal_tp(), int_tp()],
            vec![decimal_tp(), int_tp()],
            vec![SerializeMode::Normal, SerializeMode::Normal],
        ),
        (
            vec![uint_tp(), int_tp()],
            vec![int_tp(), int_tp()],
            vec![SerializeMode::NeedSignFlag, SerializeMode::Normal],
        ),
        (
            vec![int_tp()],
            vec![uint_tp()],
            vec![SerializeMode::NeedSignFlag],
        ),
        (
            vec![int_tp(), binary_string_tp()],
            vec![int_tp(), binary_string_tp()],
            vec![SerializeMode::Normal, SerializeMode::KeepVarColumnLength],
        ),
        (
            vec![binary_string_tp()],
            vec![binary_string_tp()],
            vec![SerializeMode::KeepVarColumnLength],
        ),
        (
            vec![string_tp(), binary_string_tp()],
            vec![string_tp(), binary_string_tp()],
            vec![
                SerializeMode::KeepVarColumnLength,
                SerializeMode::KeepVarColumnLength,
            ],
        ),
        (
            vec![string_tp(), decimal_tp()],
            vec![string_tp(), decimal_tp()],
            vec![
                SerializeMode::KeepVarColumnLength,
                SerializeMode::KeepVarColumnLength,
            ],
        ),
        (
            vec![
                set_tp(),
                json_tp(),
                decimal_tp(),
                enum_tp(),
            ],
            vec![
                set_tp(),
                json_tp(),
                decimal_tp(),
                enum_tp(),
            ],
            vec![SerializeMode::KeepVarColumnLength; 4],
        ),
        (
            vec![enum_with_int_flag(), enum_tp()],
            vec![enum_with_int_flag(), enum_tp()],
            vec![SerializeMode::Normal, SerializeMode::Normal],
        ),
    ];
    for (build_keys, probe_keys, expected) in cases {
        let keys: Vec<usize> = (0..build_keys.len()).collect();
        let result = new_table_meta(
            &keys,
            &build_keys,
            &build_keys,
            &probe_keys,
            None,
            Some(&[]),
            false,
        );
        assert_eq!(result.serialize_modes, expected);
    }
    let mixed = new_table_meta(
        &[0, 1],
        &[int_tp(), binary_string_tp()],
        &[int_tp(), binary_string_tp()],
        &[uint_tp(), binary_string_tp()],
        None,
        Some(&[]),
        false,
    );
    assert_eq!(
        mixed.serialize_modes,
        [SerializeMode::NeedSignFlag, SerializeMode::Normal]
    );
}

#[test]
fn test_join_table_meta_row_columns_order_source() {
    // Source: pkg/executor/join/join_table_meta_test.go:227-272 (TestJoinTableMetaRowColumnsOrder).
    let result = new_table_meta(
        &[2],
        &[int_tp(), int_tp(), int_tp()],
        &[int_tp()],
        &[int_tp()],
        None,
        Some(&[0, 1, 2]),
        false,
    );
    assert_eq!(result.row_columns_order, [2, 0, 1]);
    // setupColumnOrder tests len(columnsUsedByOtherCondition), not nil.
    // An allocated empty list must not advance late reconstruction past keys.
    for other in [None, Some(&[][..])] {
        let result = new_table_meta(
            &[2],
            &vec![int_tp(); 3],
            &[int_tp()],
            &[int_tp()],
            other,
            Some(&[0, 1, 2]),
            false,
        );
        assert_eq!(result.row_columns_order, [2, 0, 1]);
        assert_eq!(result.column_count_needed_for_other_condition, 0);
    }

    let result = new_table_meta(
        &[0],
        &[
            string_tp(),
            string_tp(),
            date_tp(),
            decimal_tp(),
        ],
        &[string_tp()],
        &[string_tp()],
        Some(&[3, 2]),
        Some(&[]),
        false,
    );
    assert_eq!(result.row_columns_order, [3, 2]);

    let result = new_table_meta(
        &[0],
        &[
            string_tp(),
            string_tp(),
            date_tp(),
            decimal_tp(),
            int_tp(),
        ],
        &[string_tp()],
        &[string_tp()],
        None,
        Some(&[4, 1, 0, 2, 3]),
        false,
    );
    assert_eq!(result.row_columns_order, [4, 1, 0, 2, 3]);
}

#[test]
fn test_join_table_meta_null_map_length_source() {
    // Source: pkg/executor/join/join_table_meta_test.go:274-327 (TestJoinTableMetaNullMapLength).
    let cases = [
        (vec![int_tp()], false, Some(&[][..]), 1),
        (vec![int_tp(); 9], false, None, 2),
        (vec![string_tp()], false, Some(&[][..]), 0),
        (vec![int_tp()], true, None, 4),
        (
            vec![string_tp(), int_tp()],
            true,
            Some(&[1][..]),
            4,
        ),
        (
            vec![string_tp(), int_tp()],
            true,
            Some(&[0][..]),
            4,
        ),
        (
            vec![string_tp(), string_tp()],
            true,
            Some(&[][..]),
            4,
        ),
    ];
    for (build, used_flag, output, expected) in cases {
        let result = new_table_meta(
            &[0],
            &build,
            &build[..1],
            &build[..1],
            None,
            output,
            used_flag,
        );
        assert_eq!(result.null_map_length, expected);
    }
}
