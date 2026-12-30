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

//! Exact root-package test obligations from Go `pkg/tablecodec`.

use std::collections::BTreeMap;

/// Go `time.UTC`, the zone these source tests encode and decode in.
const UTC: tidb_datatype::SessionTimeZone = tidb_datatype::SessionTimeZone::Named(tidb_go_zoneinfo::Location::UTC);
use tidb_codec::{cut_one, decode_int, decode_one, encode_bytes, encode_int, encode_key, Encoder, BYTES_FLAG, DECIMAL_FLAG};
use tidb_tablecodec::table_key::decode_table_id;
use tidb_rowcodec::{encode_row, ColumnInfo};
use tidb_datatype::{BinaryLiteral, BinaryLiteralWidth, CoreTime, Datum, Decimal, FieldType, FieldTypeCode, MySqlDuration, MysqlEnum, MysqlSet, Time, TimeType, UNSPECIFIED_LENGTH};
use tidb_charset::Collation;
use tidb_tablecodec::table_key::TABLE_PREFIX;
use tidb_tablecodec::table_key::RECORD_ROW_KEY_LEN;
use tidb_tablecodec::table_key::META_PREFIX;
use tidb_tablecodec::table_key::RecordHandle;
use tidb_tablecodec::table_key::KeyHead;
use tidb_tablecodec::table_key::truncate_to_row_key_len;
use tidb_tablecodec::table_key::get_table_handle_key_range;
use tidb_tablecodec::table_key::gen_table_record_prefix;
use tidb_tablecodec::table_key::gen_table_prefix;
use tidb_tablecodec::table_key::gen_table_index_prefix;
use tidb_tablecodec::table_key::encode_table_prefix;
use tidb_tablecodec::table_key::encode_table_index_prefix;
use tidb_tablecodec::table_key::{encode_common_row_key_into, encode_row_key_with_handle};
use tidb_tablecodec::table_key::encode_record_key;
use tidb_tablecodec::table_key::encode_meta_key_prefix;
use tidb_tablecodec::table_key::encode_index_seek_key;
use tidb_tablecodec::table_key::encode_row_key;
use tidb_tablecodec::table_key::decode_row_key;
use tidb_tablecodec::table_key::decode_record_key;
use tidb_tablecodec::table_key::encode_meta_key;
use tidb_tablecodec::table_key::decode_key_head;
use tidb_tablecodec::table_key::{decode_index_key, decode_index_key_bytes};
use tidb_tablecodec::table_key::decode_meta_key;
use tidb_tablecodec::table_key::decode_index_id;
use tidb_tablecodec::table_key::cut_row_key_prefix;
use tidb_tablecodec::table_key::cut_index_prefix;
use tidb_tablecodec::{cut_index_key, cut_index_key_by_ids, cut_table_row, decode_column_value, decode_handle_in_index_value, decode_index_handle, decode_index_kv, decode_table_row_into_map, decode_table_row_to_map, decode_temp_index_value, encode_handle_in_unique_index_value, encode_old_table_row, encode_table_row, encode_value, filter_overwritten_temp_index_values, generate_index_key, generate_index_value, get_table_index_key_range, index_key_to_temp_index_key, index_kv_is_unique, is_record_key, is_table_key, split_index_value, temp_index_key_to_index_key, temp_index_value_is_untouched, truncate_index_value, unflatten_datum, unflatten_datums, verify_table_ids_for_ranges, HandleStatus, IndexColumn, IndexInfo, TableColumn, TableInfo, TableKeyRange, TempIndexValue, TempIndexValueElem, COMMON_HANDLE_FLAG, INDEX_ID_MASK, INDEX_VERSION_FLAG, PARTITION_ID_FLAG};
use tidb_tablecodec::table_key::is_index_key;
use tidb_tablecodec::table_key::is_temp_index_key;
use tidb_tablecodec::table_key::is_untouched_index_kv;
use tidb_tablecodec::table_key::UNCOMMITTED_INDEX_KV_FLAG;
use tidb_kv::{CommonHandle, Handle, IntHandle, PartitionHandle};

fn int_handle(value: i64) -> Handle {
    IntHandle::new(value).into()
}

fn common_handle(encoded: Vec<u8>) -> Handle {
    CommonHandle::new(encoded).unwrap().into()
}

fn partition_handle(partition_id: i64, handle: Handle) -> Handle {
    PartitionHandle::new(partition_id, Some(handle)).into()
}

fn field(code: FieldTypeCode) -> FieldType {
    FieldType::new(code)
}

fn table_column(id: i64, offset: usize, code: FieldTypeCode) -> TableColumn {
    TableColumn {
        id,
        offset,
        field_type: field(code),
        primary_key: false,
        changing_field_type: None,
    }
}

/// Source: `tablecodec_test.go::TestTableCodec`.
/// [`generate_index_value`] of `index` of `table`.
#[allow(clippy::too_many_arguments)]
fn index_value(
    use_new_collation: bool,
    timezone: Option<&tidb_datatype::SessionTimeZone>,
    table: &TableInfo,
    index: &IndexInfo,
    need_restored_data: bool,
    distinct: bool,
    untouched: bool,
    indexed_values: &[Datum],
    handle: &tidb_kv::Handle,
    partition_id: i64,
    handle_restored_data: &[Datum],
) -> Result<Vec<u8>, tidb_tablecodec::TableIndexError> {
    generate_index_value(
        use_new_collation,
        timezone,
        table.is_common_handle && table.common_handle_version == 1,
        index.global,
        &index.columns,
        need_restored_data,
        distinct,
        untouched,
        indexed_values,
        tidb_tablecodec::IndexValueHandle::from(handle),
        partition_id,
        handle_restored_data,
        |offset| table.columns.get(offset).map(std::borrow::Cow::Borrowed),
        || tidb_tablecodec::common_pk_restored_column_ids(use_new_collation, table),
    )
}

#[test]
fn test_table_codec() {
    let key = encode_row_key_with_handle(1, &RecordHandle::Int(2));
    assert_eq!(decode_row_key(&key).unwrap(), RecordHandle::Int(2));
    let mut encoded = Vec::new();
    encode_int(&mut encoded, 2);
    assert_eq!(tidb_tablecodec::table_key::encode_row_key(1, &encoded), key);

    let start = encode_row_key_with_handle(100, &RecordHandle::Int(100));
    assert_eq!(start.len(), RECORD_ROW_KEY_LEN);
    assert_eq!(decode_row_key(&start).unwrap(), RecordHandle::Int(100));
    let end = encode_row_key_with_handle(100, &RecordHandle::Int(101));
    assert!(start < end);
    assert_eq!(tidb_kv::Key::from_bytes(start).prefix_next().as_bytes(), end);
}

/// Source: `tablecodec_test.go::TestTableCodecInvalid`.
#[test]
fn test_table_codec_invalid() {
    let mut handle = Vec::new();
    encode_int(&mut handle, -9_078_412_423_848_787_968);
    handle.push(b'0');
    let error = decode_row_key(&tidb_tablecodec::table_key::encode_row_key(100, &handle)).unwrap_err();
    assert_eq!(error.mysql_error_code(), 8221);
}

/// Source: `tablecodec_test.go::TestRowCodec`.
#[test]
fn test_row_codec() {
    let columns = BTreeMap::from([
        (1, field(FieldTypeCode::LongLong)),
        (2, field(FieldTypeCode::Varchar)),
        (3, field(FieldTypeCode::NewDecimal)),
        (
            4,
            field(FieldTypeCode::Enum).with_elems(["a"].map(String::from)),
        ),
        (
            5,
            field(FieldTypeCode::Set).with_elems(["a"].map(String::from)),
        ),
        (6, field(FieldTypeCode::Bit).with_flen(8)),
    ]);
    let row = vec![
        Datum::Int(100),
        Datum::new_bytes_datum(b"abc"),
        Datum::Decimal(Decimal::from_literal("1")),
        Datum::Enum(MysqlEnum::new("a", 1), Collation::Binary),
        Datum::Set(MysqlSet::new("a", 1), Collation::Binary),
        Datum::Bit(BinaryLiteral::from(vec![100])),
    ];
    let ids = [1, 2, 3, 4, 5, 6];
    for new_format in [false, true] {
        let encoded = encode_table_row(Some(&UTC), &row, &ids, new_format, None).unwrap();
        let decoded = decode_table_row_to_map(&encoded, &columns, Some(&UTC)).unwrap();
        assert_eq!(decoded.len(), row.len());
        assert_eq!(decoded[&1], row[0]);
        assert_eq!(decoded[&2].as_raw_bytes(), row[1].as_raw_bytes());
        assert_eq!(decoded[&3], row[2]);
        assert_eq!(decoded[&4], row[3]);
        assert_eq!(decoded[&5], row[4]);
        assert_eq!(decoded[&6], row[5]);

        let requested = BTreeMap::from([
            (1, field(FieldTypeCode::LongLong)),
            (2, field(FieldTypeCode::Varchar)),
            (99, field(FieldTypeCode::Float)),
        ]);
        let decoded = decode_table_row_to_map(&encoded, &requested, Some(&UTC)).unwrap();
        assert_eq!(decoded.len(), 2);
        assert_eq!(decoded[&1], row[0]);
        assert_eq!(decoded[&2].as_raw_bytes(), row[1].as_raw_bytes());
        assert!(!decoded.contains_key(&99));
    }
    assert_eq!(
        encode_old_table_row(Some(&UTC), &[] as &[Datum], &[]).unwrap(),
        [tidb_codec::NIL_FLAG]
    );

    // Preserve the benchmark's zero enum/set and float32 encoding vectors.
    for datum in [
        Datum::Enum(MysqlEnum::new("a", 0), Collation::Binary),
        Datum::Set(MysqlSet::new("a", 0), Collation::Binary),
        Datum::Float32(1.5),
    ] {
        assert!(!encode_value(Some(&UTC), &datum).unwrap().is_empty());
    }
}

/// Source: `tablecodec_test.go::TestDecodeColumnValue`.
#[test]
fn test_decode_column_value() {
    let timestamp = Time::new(
        CoreTime::from_date(2026, 7, 23, 12, 34, 56, 0),
        TimeType::Timestamp,
        0,
    )
    .unwrap();
    let cases = [
        (Datum::Time(timestamp), field(FieldTypeCode::Timestamp)),
        (
            Datum::Set(MysqlSet::new("a", 1), Collation::Binary),
            field(FieldTypeCode::Set).with_elems(["a", "b", "c"].map(String::from)),
        ),
        (
            Datum::Bit(BinaryLiteral::from_uint(
                3_223_600,
                Some(BinaryLiteralWidth::try_from(3_u8).unwrap()),
            )),
            field(FieldTypeCode::Bit).with_flen(24),
        ),
        (
            Datum::Enum(MysqlEnum::default(), Collation::Binary),
            field(FieldTypeCode::Enum),
        ),
    ];
    for (datum, field_type) in cases {
        let encoded = encode_value(Some(&UTC), &datum).unwrap();
        assert_eq!(
            decode_column_value(&encoded, &field_type, Some(&UTC)).unwrap(),
            datum
        );
    }
}

#[test]
fn enum_and_set_column_values_preserve_non_utf8_element_bytes() {
    let enum_value = Datum::Enum(MysqlEnum::new(vec![0xff], 1), Collation::Binary);
    let enum_type = field(FieldTypeCode::Enum).with_elems([vec![0xff]]);
    let decoded = decode_column_value(
        &encode_value(Some(&UTC), &enum_value).unwrap(),
        &enum_type,
        Some(&UTC),
    )
    .unwrap();
    match decoded {
        Datum::Enum(value, _) => assert_eq!(value.name_bytes(), &[0xff]),
        other => panic!("unexpected enum datum: {other:?}"),
    }

    let set_value = Datum::Set(MysqlSet::new(vec![0xfe], 1), Collation::Binary);
    let set_type = field(FieldTypeCode::Set).with_elems([vec![0xfe]]);
    let decoded = decode_column_value(
        &encode_value(Some(&UTC), &set_value).unwrap(),
        &set_type,
        Some(&UTC),
    )
    .unwrap();
    match decoded {
        Datum::Set(value, _) => assert_eq!(value.name_bytes(), &[0xfe]),
        other => panic!("unexpected set datum: {other:?}"),
    }
}

/// Source: `tablecodec_test.go::TestUnflattenDatums`.
#[test]
fn test_unflatten_datums() {
    let mut values = vec![Datum::Int(1)];
    unflatten_datums(&mut values, &[field(FieldTypeCode::LongLong)], Some(&UTC)).unwrap();
    assert_eq!(values, [Datum::Int(1)]);

    let mut values = vec![Datum::new_bytes_datum(b"aaa")];
    let blob = field(FieldTypeCode::Blob).with_collation(Collation::Utf8Mb4UnicodeCi);
    unflatten_datums(&mut values, &[blob], Some(&UTC)).unwrap();
    assert_eq!(values[0].collation(), Some(Collation::Utf8Mb4UnicodeCi));
}

#[test]
fn unflatten_moves_payloads_and_leaves_the_failing_datum_unchanged() {
    let field = field(FieldTypeCode::Blob).with_collation(Collation::Utf8Mb4Bin);
    let shared = tidb_goruntime::GoString::from_bytes(vec![0xfe; 4096]);
    let mut values = [
        Datum::Bytes(vec![0xff; 4096]),
        Datum::String(tidb_datatype::StringDatum::from_go_string(
            shared,
            Collation::Binary,
        )),
        Datum::Int(12),
        Datum::Bytes(vec![b'z']),
    ];
    let first = values[0].go_bytes().as_ptr();
    let second = values[1].go_bytes().as_ptr();
    let fields = [field.clone(), field.clone(), field.clone(), field];
    assert!(matches!(
        unflatten_datums(&mut values, &fields, Some(&UTC)),
        Err(tidb_tablecodec::TableRowError::InvalidDatum("string"))
    ));
    assert_eq!(values[0].go_bytes().as_ptr(), first);
    assert_eq!(values[1].go_bytes().as_ptr(), second);
    assert_eq!(values[0].collation(), Some(Collation::Utf8Mb4Bin));
    assert_eq!(values[1].collation(), Some(Collation::Utf8Mb4Bin));
    assert_eq!(values[2], Datum::Int(12));
    assert_eq!(values[3], Datum::Bytes(vec![b'z']));
}

#[test]
fn decode_compact_column_reuses_a_same_width_string_buffer() {
    let field = field(FieldTypeCode::Blob).with_collation(Collation::Utf8Mb4Bin);
    let next = Datum::Bytes(vec![0xfa; 4096]);
    let encoded = encode_value(Some(&UTC), &next).unwrap();
    let mut output = Datum::new_collation_string_datum(vec![0xff; 4096], Collation::Binary);
    let pointer = output.go_bytes().as_ptr();

    tidb_tablecodec::decode_column_value_into(&encoded, &field, Some(&UTC), &mut output).unwrap();
    assert_eq!(output.go_bytes().as_ptr(), pointer);
    assert_eq!(output.go_bytes(), next.go_bytes());
    assert_eq!(output.collation(), Some(Collation::Utf8Mb4Bin));
    assert!(tidb_tablecodec::decode_column_value_into(
        &encoded[..encoded.len() - 1],
        &field,
        Some(&UTC),
        &mut output,
    )
    .is_err());
    assert_eq!(output.go_bytes().as_ptr(), pointer);
    assert_eq!(output.go_bytes(), next.go_bytes());
}

#[test]
fn decode_compact_column_in_place_retains_the_encoded_payload() {
    let field = field(FieldTypeCode::Blob).with_collation(Collation::Utf8Mb4Bin);
    let original = Datum::Bytes(vec![0xfa; 4096]);
    let encoded = encode_value(Some(&UTC), &original).unwrap();
    let (_, bytes) = tidb_codec::decode_compact_bytes(&encoded[1..]).unwrap();
    let pointer = bytes.as_ptr();
    let mut value = Datum::Bytes(encoded);

    tidb_tablecodec::decode_column_value_in_place(&mut value, &field, Some(&UTC)).unwrap();
    assert_eq!(value.go_bytes().as_ptr(), pointer);
    assert_eq!(value.go_bytes(), original.go_bytes());
    assert_eq!(value.collation(), Some(Collation::Utf8Mb4Bin));

    let mut invalid = Datum::Bytes(vec![tidb_codec::COMPACT_BYTES_FLAG, 2]);
    let before = invalid.clone();
    assert!(
        tidb_tablecodec::decode_column_value_in_place(&mut invalid, &field, Some(&UTC)).is_err()
    );
    assert_eq!(invalid, before);
}

/// Go `Unflatten`'s duration arm reads `datum.GetInt64()`, the `d.i` slot
/// that holds the nanoseconds of the KindMysqlDuration datum an index key
/// decodes into, so a TIME column read back from an index entry restores.
#[test]
fn unflatten_restores_a_duration_decoded_from_an_index_key() {
    let mut time = field(FieldTypeCode::Duration);
    time.set_decimal(2);
    let decoded = Datum::Duration(tidb_datatype::MySqlDuration::from_raw_parts(36_000_000_000_000, 6));
    let restored = unflatten_datum(decoded, &time, Some(&UTC)).unwrap();
    assert_eq!(
        restored,
        Datum::Duration(tidb_datatype::MySqlDuration::from_raw_parts(36_000_000_000_000, 2))
    );
    let from_row = unflatten_datum(Datum::Int(36_000_000_000_000), &time, Some(&UTC)).unwrap();
    assert_eq!(from_row, restored);
}

/// Source: `tablecodec_test.go::TestTimeCodec`.
#[test]
fn test_time_codec() {
    let timestamp = Time::new(
        CoreTime::from_date(2016, 6, 23, 11, 30, 45, 0),
        TimeType::Timestamp,
        0,
    )
    .unwrap();
    let duration = MySqlDuration::new(12, 59, 59, 999_999, 6).unwrap();
    let row = [
        Datum::Int(100),
        Datum::new_bytes_datum(b"abc"),
        Datum::Time(timestamp),
        Datum::Duration(duration),
    ];
    let columns = BTreeMap::from([
        (1, field(FieldTypeCode::LongLong)),
        (2, field(FieldTypeCode::Varchar)),
        (3, field(FieldTypeCode::Timestamp)),
        (4, field(FieldTypeCode::Duration).with_decimal(6)),
    ]);
    let encoded = encode_table_row(Some(&UTC), &row, &[1, 2, 3, 4], true, None).unwrap();
    let decoded = decode_table_row_to_map(&encoded, &columns, Some(&UTC)).unwrap();
    assert_eq!(decoded[&1], row[0]);
    assert_eq!(decoded[&2].as_raw_bytes(), row[1].as_raw_bytes());
    assert_eq!(decoded[&3], row[2]);
    assert_eq!(decoded[&4], row[3]);
}

/// Source: `tablecodec_test.go::TestCutRow`.
#[test]
fn test_cut_row() {
    let row = [
        Datum::Int(100),
        Datum::new_bytes_datum(b"abc"),
        Datum::Decimal(Decimal::from_literal("1")),
    ];
    let encoded = encode_old_table_row(Some(&UTC), &row, &[1, 2, 3]).unwrap();
    let cut = cut_table_row(&encoded, &BTreeMap::from([(1, 0), (2, 1), (3, 2)]), <[u8]>::to_vec).unwrap();
    for (value, expected) in cut.into_iter().zip(row) {
        assert_eq!(decode_one(&value.unwrap()).unwrap().1, expected);
    }
    assert!(cut_table_row(&[tidb_codec::NIL_FLAG], &BTreeMap::new(), <[u8]>::to_vec)
        .unwrap()
        .is_empty());
    assert!(cut_table_row(&[], &BTreeMap::new(), <[u8]>::to_vec).unwrap().is_empty());
}

#[test]
fn cut_legacy_row_counts_repeated_ids_toward_the_projection_limit() {
    let row = encode_old_table_row(Some(&UTC), &[Datum::Int(1), Datum::Int(2), Datum::Int(3)], &[4, 4, 5])
    .unwrap();
    let offsets = BTreeMap::from([(4, 0), (5, 1)]);
    let expected = tidb_codec::encode_value(&[Datum::Int(2)]).unwrap();
    assert_eq!(cut_table_row(&row, &offsets, <[u8]>::to_vec).unwrap(), [Some(expected.clone()), None]);
    let borrowed = tidb_tablecodec::cut_table_row_refs(&row, &offsets).unwrap();
    assert_eq!(borrowed, [Some(expected.as_slice()), None]);
    assert_eq!(borrowed[0].unwrap().as_ptr(), row[6..].as_ptr());
}

fn encoded_index_key() -> (Vec<Datum>, Vec<u8>) {
    let values = vec![
        Datum::Int(1),
        Datum::new_bytes_datum(b"abc"),
        Datum::Real(5.5),
        Datum::Int(100),
    ];
    let encoded = encode_key(&values).unwrap();
    (values, encode_index_seek_key(4, 5, &encoded))
}

/// Source: `tablecodec_test.go::TestCutKeyNew`.
#[test]
fn test_cut_key_new() {
    let (values, key) = encoded_index_key();
    let (cut, handle) = cut_index_key(&key, 3, 3, <[u8]>::to_vec).unwrap();
    for (encoded, expected) in cut.iter().zip(&values) {
        assert_eq!(&decode_one(encoded).unwrap().1, expected);
    }
    assert_eq!(decode_one(handle).unwrap().1, Datum::Int(100));
}

/// Source: `tablecodec_test.go::TestCutKey`.
#[test]
fn test_cut_key() {
    let (values, key) = encoded_index_key();
    let (cut, handle) = cut_index_key_by_ids(&key, &[1, 2, 3]).unwrap();
    for (id, expected) in [1, 2, 3].iter().zip(&values) {
        assert_eq!(&decode_one(&cut[id]).unwrap().1, expected);
    }
    assert_eq!(decode_one(handle).unwrap().1, Datum::Int(100));
}

/// Source: `tablecodec_test.go::TestDecodeBadDecical`.
#[test]
fn test_decode_bad_decical() {
    let malformed = [DECIMAL_FLAG, 1, 0];
    assert!(std::panic::catch_unwind(|| decode_one(&malformed))
        .expect("malformed decimal decoding must not panic")
        .is_err());
}

/// Source: `tablecodec_test.go::TestIndexKey`.
#[test]
fn test_index_key() {
    assert_eq!(
        decode_key_head(&encode_index_seek_key(4, 5, &[])).unwrap(),
        KeyHead::Index {
            table_id: 4,
            index_id: 5,
        }
    );
}

/// Source: `tablecodec_test.go::TestRecordKey`.
#[test]
fn test_record_key() {
    let handle = RecordHandle::Int(u32::MAX.into());
    let key = encode_row_key_with_handle(55, &handle);
    assert_eq!(
        decode_key_head(&key).unwrap(),
        KeyHead::Record { table_id: 55 }
    );
    assert_eq!(decode_record_key(&key).unwrap(), (55, handle.clone()));
    assert_eq!(
        encode_record_key(&gen_table_record_prefix(55), &handle),
        key
    );
    assert!(decode_record_key(&[]).is_err());
    assert!(decode_record_key(b"abcdefghijklmnopqrstuvwxyz").is_err());
    assert_eq!(decode_table_id(&[]), 0);

    assert_eq!(
        encode_record_key(
            &gen_table_record_prefix(1),
            &RecordHandle::partition(42, RecordHandle::Int(9)),
        ),
        encode_row_key_with_handle(42, &RecordHandle::Int(9))
    );

    // Direct port of pkg/table/tables/tables_test.go::TestRowKeyCodec.
    for (table_id, handle) in [(1, 1_234_567_890), (2, 1), (3, -1), (4, -1)] {
        let key = encode_row_key_with_handle(table_id, &RecordHandle::Int(handle));
        assert_eq!(
            decode_record_key(&key),
            Ok((table_id, RecordHandle::Int(handle)))
        );
        assert_eq!(decode_row_key(&key), Ok(RecordHandle::Int(handle)));
    }

    for invalid in [
        "",
        "x",
        "t1",
        "t12345678",
        "t12345678_i",
        "t12345678_r1",
        "t12345678_r1234567",
    ] {
        assert!(decode_row_key(invalid.as_bytes()).is_err(), "{invalid:?}");
    }

    // Raw row-key encoding preserves opaque handle bytes.
    for table_id in [i64::MIN, -1, 0, 1, 55, i64::MAX] {
        let mut prefix = vec![b't'];
        encode_int(&mut prefix, table_id);
        prefix.extend_from_slice(b"_r");
        assert_eq!(gen_table_record_prefix(table_id), prefix);

        let handle = [0x00, 0x7f, 0x80, 0xff];
        let mut expected = prefix;
        expected.extend_from_slice(&handle);
        assert_eq!(encode_row_key(table_id, &handle), expected);
    }

    let prefix = gen_table_record_prefix(42);
    assert_eq!(encode_row_key(42, &[]), prefix);

    let common_handle = [1, 2, 3, 0, 4, 5, 6, 7, 8, 9, 10];
    assert_eq!(
        &encode_row_key(42, &common_handle)[prefix.len()..],
        common_handle
    );
}

/// Source: `tablecodec_test.go::TestPrefix`.
#[test]
fn test_prefix() {
    let key = encode_table_prefix(66);
    assert_eq!(decode_table_id(&key), 66);
    assert_eq!(TABLE_PREFIX, b"t");
    assert_eq!(META_PREFIX, b"m");
    assert_eq!(gen_table_prefix(66), key);
    let index = encode_table_index_prefix(66, u32::MAX.into());
    assert_eq!(
        decode_key_head(&index).unwrap(),
        KeyHead::Index {
            table_id: 66,
            index_id: u32::MAX.into(),
        }
    );
    assert_eq!(decode_index_id(&index).unwrap(), i64::from(u32::MAX));
    assert_eq!(decode_table_id(&gen_table_index_prefix(66)), 66);
    let mut extended = index;
    extended.extend_from_slice(b"xyz");
    assert_eq!(truncate_to_row_key_len(&extended).len(), RECORD_ROW_KEY_LEN);
    assert_eq!(truncate_to_row_key_len(&key).len(), key.len());
    assert!(is_record_key(&encode_row_key_with_handle(
        66,
        &RecordHandle::Int(1)
    )));
    assert!(is_index_key(&encode_table_index_prefix(66, 1)));
    assert!(is_table_key(&key));

    assert!(!b"foobar".starts_with(TABLE_PREFIX));
    assert!(gen_table_prefix(1).starts_with(TABLE_PREFIX));
}

/// Source: `tablecodec_test.go::TestDecodeIndexKey`.
#[test]
fn test_decode_index_key() {
    let values = [Datum::Int(1), Datum::new_bytes_datum(b"abc"), Datum::Real(123.45)];
    let key = encode_index_seek_key(4, 5, &encode_key(&values).unwrap());
    assert_eq!(
        decode_index_key(&key).unwrap(),
        (4, 5, vec!["1".into(), "abc".into(), "123.45".into()])
    );

    // Go BenchmarkDecodeIndexKeyCommonHandle's two-column version-one value.
    let encoded = encode_key(&[Datum::Int(1), Datum::Int(2)]).unwrap();
    let mut value = vec![0, INDEX_VERSION_FLAG, 1, COMMON_HANDLE_FLAG];
    value.extend_from_slice(&(encoded.len() as u16).to_be_bytes());
    value.extend_from_slice(&encoded);
    let decoded = decode_handle_in_index_value(&value).unwrap().unwrap();
    assert!(decoded.equal(&common_handle(encoded)));
}

#[test]
fn decode_index_key_preserves_go_string_bytes() {
    use std::borrow::Cow;
    use tidb_codec::{encode_compact_bytes, COMPACT_BYTES_FLAG};

    let mut payload = vec![BYTES_FLAG];
    encode_bytes(&mut payload, &[0, 0xfe]);
    payload.push(COMPACT_BYTES_FLAG);
    encode_compact_bytes(&mut payload, &[0xff, 0]);
    let key = encode_index_seek_key(-3, 7, &payload);

    let (table, index, values) = decode_index_key_bytes(&key).unwrap();
    assert_eq!((table, index), (-3, 7));
    assert_eq!(values.len(), 2);
    assert_eq!(values[0].as_ref(), &[0, 0xfe]);
    assert!(matches!(&values[1], Cow::Borrowed(b) if *b == [0xff, 0]
        && b.as_ptr() == key[key.len() - 2..].as_ptr()));
    assert!(decode_index_key(&key).is_err());

    let mut late_invalid = vec![b'a'; 512];
    late_invalid.push(0xff);
    let key = encode_index_seek_key(-3, 7, &encode_key(&[Datum::new_bytes_datum(late_invalid)]).unwrap());
    assert!(decode_index_key(&key).is_err());

    for tail in [
        &[COMPACT_BYTES_FLAG, 6, 1][..],
        &[BYTES_FLAG, 1, 0, 0, 0, 0, 0, 0, 0, 247],
        &[0xff],
    ] {
        let key = encode_index_seek_key(-3, 7, tail);
        assert!(decode_index_key_bytes(&key).is_err());
        assert!(decode_index_key(&key).is_err());
    }
}

#[test]
fn decode_compact_index_text_across_validation_blocks() {
    use tidb_codec::{encode_compact_bytes, COMPACT_BYTES_FLAG};

    let mut text = "a".repeat(32 * 1024 - 1);
    text.push('🚀');
    text.push_str(&"z".repeat(256 * 1024));
    let mut value = vec![COMPACT_BYTES_FLAG];
    encode_compact_bytes(&mut value, text.as_bytes());
    let key = encode_index_seek_key(-3, 7, &value);
    assert_eq!(decode_index_key(&key).unwrap().2, [text]);

    *value.last_mut().unwrap() = 0xff;
    assert!(decode_index_key(&encode_index_seek_key(-3, 7, &value)).is_err());
}

/// Source: `tablecodec_test.go::TestCutPrefix`.
#[test]
fn test_cut_prefix() {
    let key = encode_table_index_prefix(42, 666);
    assert_eq!(cut_row_key_prefix(&key), [0x80, 0, 0, 0, 0, 0, 2, 0x9a]);
    assert!(cut_index_prefix(&key).is_empty());
}

/// Source: `tablecodec_test.go::TestRange`.
#[test]
fn test_range() {
    let (start_22, end_22) = get_table_handle_key_range(22);
    let (start_23, end_23) = get_table_handle_key_range(23);
    assert!(start_22 < end_22 && end_22 < start_23 && start_23 < end_23);
    let (start_666, end_666) = get_table_index_key_range(42, 666);
    let (start_667, end_667) = get_table_index_key_range(42, 667);
    assert!(start_666 < end_666 && end_666 < start_667 && start_667 < end_667);
    assert_eq!(
        start_22,
        [b't', 0x80, 0, 0, 0, 0, 0, 0, 22, b'_', b'r', 0, 0, 0, 0, 0, 0, 0, 0,]
    );
    assert_eq!(
        end_22,
        [
            b't', 0x80, 0, 0, 0, 0, 0, 0, 22, b'_', b'r', 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff,
            0xff,
        ]
    );
}

/// Source: `tablecodec_test.go::TestDecodeAutoIDMeta`.
#[test]
fn test_decode_auto_id_meta() {
    let encoded = [
        0x6d, 0x44, 0x42, 0x3a, 0x35, 0x36, 0x0, 0x0, 0x0, 0xfc, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0,
        0x68, 0x54, 0x49, 0x44, 0x3a, 0x31, 0x30, 0x38, 0x0, 0xfe,
    ];
    assert_eq!(
        decode_meta_key(&encoded).unwrap(),
        (b"DB:56".to_vec(), b"TID:108".to_vec())
    );
    assert_eq!(encode_meta_key(b"DB:56", b"TID:108"), encoded);
    assert!(encoded.starts_with(&encode_meta_key_prefix(b"DB:56")));
    let mut with_remainder = encoded.to_vec();
    with_remainder.extend_from_slice(b"ignored");
    assert_eq!(
        decode_meta_key(&with_remainder),
        Ok((b"DB:56".to_vec(), b"TID:108".to_vec()))
    );
}

/// Source: `tablecodec_test.go::TestError`.
#[test]
fn test_error() {
    use tidb_tablecodec::table_key::TableKeyError;

    assert_eq!(TableKeyError::InvalidKey.mysql_error_code(), 8221);
    assert_eq!(TableKeyError::InvalidRecordKey.mysql_error_code(), 8045);
    assert_eq!(TableKeyError::InvalidIndexKey.mysql_error_code(), 8222);
}

/// Source: `tablecodec_test.go::TestUntouchedIndexKValue`.
#[test]
fn test_untouched_index_kvalue() {
    let mut key = encode_table_index_prefix(1, 1);
    let legacy = [0, 0, 0, 0, 0, 0, 0, 1, UNCOMMITTED_INDEX_KV_FLAG];
    assert!(is_untouched_index_kv(&key, &legacy));
    assert!(!is_untouched_index_kv(&key, &[0, INDEX_VERSION_FLAG, 1]));
    assert!(is_untouched_index_kv(
        &key,
        &[1, INDEX_VERSION_FLAG, 1, UNCOMMITTED_INDEX_KV_FLAG]
    ));
    let marker_like =
        encode_handle_in_unique_index_value(&int_handle(0x017d_0100_0000_0031), false);
    assert!(!is_untouched_index_kv(&key, &marker_like));
    index_key_to_temp_index_key(&mut key).unwrap();
    assert!(is_untouched_index_kv(&key, &legacy));
    let deleted = TempIndexValueElem {
        value: Vec::new(),
        handle: Some(int_handle(1)),
        key_version: b'b',
        delete: true,
        distinct: true,
        global: false,
    };
    let mut encoded = Vec::new();
    deleted.encode(&mut encoded).unwrap();
    assert!(!is_untouched_index_kv(&key, &encoded));
}

/// Source: `tablecodec_test.go::TestTempIndexKey`.
#[test]
fn test_temp_index_key() {
    let mut key = encode_index_seek_key(4, 5, &encode_key(&[Datum::Int(1)]).unwrap());
    index_key_to_temp_index_key(&mut key).unwrap();
    let KeyHead::Index { table_id, index_id } = decode_key_head(&key).unwrap() else {
        panic!("expected index");
    };
    assert_eq!(table_id, 4);
    assert_ne!(index_id, 5);
    assert_eq!(index_id & INDEX_ID_MASK, 5);
    assert_eq!(decode_index_id(&key).unwrap(), index_id);
    assert!(is_temp_index_key(&key));
    temp_index_key_to_index_key(&mut key).unwrap();
    assert_eq!(
        decode_key_head(&key).unwrap(),
        KeyHead::Index {
            table_id: 4,
            index_id: 5,
        }
    );
}

fn temp_element(
    value: Vec<u8>,
    handle: Option<Handle>,
    key_version: u8,
    delete: bool,
    distinct: bool,
) -> TempIndexValueElem {
    TempIndexValueElem {
        value,
        handle,
        key_version,
        delete,
        distinct,
        global: false,
    }
}

/// Source: `tablecodec_test.go::TestTempIndexValueCodec`.
#[test]
fn test_temp_index_value_codec() {
    let normal = temp_element(
        tidb_codec::encode_value(&[Datum::Int(1)]).unwrap(),
        None,
        b'b',
        false,
        false,
    );
    let distinct = temp_element(
        encode_handle_in_unique_index_value(&int_handle(100), false),
        None,
        b'm',
        false,
        true,
    );
    let deleted = temp_element(Vec::new(), None, b'b', true, false);
    let distinct_deleted = temp_element(Vec::new(), Some(int_handle(100)), b'b', true, true);

    for element in [&normal, &distinct, &deleted, &distinct_deleted] {
        let mut encoded = Vec::new();
        element.encode(&mut encoded).unwrap();
        let decoded = decode_temp_index_value(&encoded).unwrap();
        assert_eq!(decoded.as_slice(), std::slice::from_ref(element));
    }

    let first = temp_element(
        encode_handle_in_unique_index_value(&int_handle(100), false),
        Some(int_handle(100)),
        b'm',
        false,
        true,
    );
    let second = temp_element(Vec::new(), Some(int_handle(100)), b'm', true, true);
    let third = temp_element(
        encode_handle_in_unique_index_value(&int_handle(101), false),
        Some(int_handle(101)),
        b'm',
        false,
        true,
    );
    let mut encoded = Vec::new();
    first.encode(&mut encoded).unwrap();
    second.encode(&mut encoded).unwrap();
    third.encode(&mut encoded).unwrap();
    let decoded = decode_temp_index_value(&encoded).unwrap();
    assert_eq!(decoded.len(), 3);
    assert_eq!(
        filter_overwritten_temp_index_values(vec![first.clone(), second.clone(), third.clone()]),
        [second, third]
    );
    assert!(!index_kv_is_unique(&{
        let mut value = Vec::new();
        distinct_deleted.encode(&mut value).unwrap();
        value
    }));

    let history = TempIndexValue {
        elements: vec![first],
    };
    assert!(!history.is_empty());
    assert_eq!(history.current().unwrap().key_version, b'm');
}

/// Source: `tablecodec_test.go::TestV2TableCodec`.
#[test]
fn test_v2_table_codec() {
    let mut key = vec![b'x', 0x04, 0x25, 0xd4];
    key.extend_from_slice(&encode_table_prefix(31_415_926));
    assert_eq!(decode_table_id(&key), 31_415_926);

    let mut row_key = vec![b'x', 0x04, 0x25, 0xd4];
    row_key.extend_from_slice(&encode_row_key_with_handle(
        31_415_926,
        &RecordHandle::Int(9),
    ));
    assert_eq!(decode_row_key(&row_key).unwrap(), RecordHandle::Int(9));

    assert_eq!(decode_table_id(b"x001HelloWorld"), 0);
    assert_eq!(decode_table_id(b"x001x001t123"), 0);
}

/// Source: `tablecodec_test.go::TestDecodeIndexHandleWithPartitionIDInKeyAndValue`.
#[test]
fn test_decode_index_handle_with_partition_id_in_key_and_value() {
    let mut key = encode_index_seek_key(100, 1, &encode_key(&[Datum::Int(123)]).unwrap());
    key.push(PARTITION_ID_FLAG);
    encode_int(&mut key, 42);
    key.push(tidb_codec::INT_FLAG);
    encode_int(&mut key, 999);

    let mut value = vec![0, PARTITION_ID_FLAG];
    encode_int(&mut value, 42);
    value.resize(10, 0);
    value[0] = 0;
    let handle = decode_index_handle(&key, &value, 1).unwrap().unwrap();
    let expected = partition_handle(42, int_handle(999));
    assert!(handle.equal(&expected));
    let Handle::Partition(partition) = handle else {
        panic!("expected partition handle");
    };
    assert_eq!(partition.partition_id(), 42);
    assert!(matches!(partition.inner(), Handle::Int(_)));
}

#[test]
fn index_key_decode_borrows_common_handle_fields_and_validates_the_first_field() {
    use std::borrow::Cow;
    use tidb_tablecodec::{decode_index_kv_refs, TableIndexError};

    let index_field = encode_key(&[Datum::Int(11)]).unwrap();
    let handle = encode_key(&[Datum::Bytes(vec![b'k'; 25]), Datum::Int(-7)]).unwrap();
    let index_key = encode_index_seek_key(100, 1, &index_field);
    let mut key_with_handle = index_key.clone();
    key_with_handle.extend_from_slice(&handle);
    let mut value_with_handle = vec![0, COMMON_HANDLE_FLAG];
    value_with_handle.extend_from_slice(&u16::try_from(handle.len()).unwrap().to_be_bytes());
    value_with_handle.extend_from_slice(&handle);

    for (key, value, source) in [
        (
            &key_with_handle[..],
            &[0][..],
            &key_with_handle[index_key.len()..],
        ),
        (
            &index_key[..],
            &value_with_handle[..],
            &value_with_handle[4..],
        ),
    ] {
        let (first, second) = cut_one(source).unwrap();
        let decoded =
            decode_index_kv_refs(true, key, value, 1, HandleStatus::Default, &[]).unwrap();
        assert_eq!(
            decoded,
            [
                Cow::Borrowed(&index_field[..]),
                Cow::Borrowed(first),
                Cow::Borrowed(second)
            ]
        );
        assert!(matches!(&decoded[1], Cow::Borrowed(bytes) if bytes.as_ptr() == first.as_ptr()));
        assert!(matches!(&decoded[2], Cow::Borrowed(bytes) if bytes.as_ptr() == second.as_ptr()));
    }

    let first_len = cut_one(&handle).unwrap().0.len();
    key_with_handle[index_key.len() + first_len - 2] = b'x';
    assert!(matches!(
        decode_index_kv_refs(true, &key_with_handle, &[0], 1, HandleStatus::Default, &[]),
        Err(TableIndexError::Codec(
            tidb_codec::CodecError::InvalidPaddingByte(_)
        ))
    ));
}

fn global_index_metadata(version: u8) -> (TableInfo, IndexInfo) {
    let table = TableInfo {
        columns: vec![
            table_column(1, 0, FieldTypeCode::Long),
            table_column(2, 1, FieldTypeCode::Long),
        ],
        pk_is_handle: false,
        is_common_handle: false,
        common_handle_version: 0,
        indices: Vec::new(),
    };
    let index = IndexInfo {
        id: 1,
        columns: vec![IndexColumn {
            offset: 1,
            length: UNSPECIFIED_LENGTH,
            use_changing_type: false,
        }],
        unique: true,
        global: true,
        global_index_version: version,
        primary: false,
    };
    (table, index)
}

/// Source: `tablecodec_test.go::TestUniqueGlobalIndexKeyWithNullValues`.
#[test]
fn test_unique_global_index_key_with_null_values() {
    let (table, index) = global_index_metadata(1);
    let handle = partition_handle(42, int_handle(999));
    let mut non_null = [Datum::Int(123)];
    let (key, distinct) = generate_index_key(
        Encoder::new(true),
        Some(&UTC),
        &table,
        &index,
        100,
        &mut non_null,
        Some(&handle),
    )
    .unwrap();
    assert!(distinct);
    assert!(!key.contains(&PARTITION_ID_FLAG));

    let mut null = [Datum::Null];
    let (key, distinct) = generate_index_key(
        Encoder::new(true),
        Some(&UTC),
        &table,
        &index,
        100,
        &mut null,
        Some(&handle),
    )
    .unwrap();
    assert!(!distinct);
    assert!(key.contains(&PARTITION_ID_FLAG));

    let value = index_value(
        true,
        Some(&UTC),
        &table,
        &index,
        false,
        true,
        false,
        &[Datum::Int(123)],
        &int_handle(999),
        42,
        &[],
    )
    .unwrap();
    assert!(value.contains(&PARTITION_ID_FLAG));
    let partition_id = split_index_value(&value).unwrap().partition_id.unwrap();
    assert_eq!(decode_int(&partition_id).unwrap(), (&[][..], 42));

    let (table, legacy) = global_index_metadata(0);
    let mut null = [Datum::Null];
    let (legacy_key, distinct) = generate_index_key(
        Encoder::new(true),
        Some(&UTC),
        &table,
        &legacy,
        100,
        &mut null,
        Some(&int_handle(999)),
    )
    .unwrap();
    assert!(!distinct);
    assert!(!legacy_key.contains(&PARTITION_ID_FLAG));
}

/// Source: `bench_test.go::TestBenchDaily`.
#[test]
fn test_bench_daily() {
    for _ in 0..100 {
        let key = encode_row_key_with_handle(100, &RecordHandle::Int(100));
        assert_eq!(decode_row_key(&key).unwrap(), RecordHandle::Int(100));
        assert!(is_record_key(&key));
        let value = encode_value(Some(&UTC), &Datum::Int(100)).unwrap();
        assert_eq!(decode_one(&value).unwrap().1, Datum::Int(100));
    }
}

/// Source support: table-range verification at the end of `tablecodec.go`.
#[test]
fn verify_table_id_for_ranges() {
    let partitions = vec![
        vec![
            TableKeyRange {
                start_key: encode_row_key_with_handle(11, &RecordHandle::Int(1)),
                end_key: encode_row_key_with_handle(11, &RecordHandle::Int(2)),
            },
            TableKeyRange {
                start_key: encode_row_key_with_handle(11, &RecordHandle::Int(3)),
                end_key: encode_row_key_with_handle(11, &RecordHandle::Int(4)),
            },
        ],
        vec![TableKeyRange {
            start_key: encode_row_key_with_handle(12, &RecordHandle::Int(1)),
            end_key: encode_row_key_with_handle(12, &RecordHandle::Int(2)),
        }],
    ];
    assert_eq!(verify_table_ids_for_ranges(&partitions).unwrap(), [11, 12]);

    let invalid = vec![vec![
        TableKeyRange {
            start_key: encode_row_key_with_handle(11, &RecordHandle::Int(1)),
            end_key: Vec::new(),
        },
        TableKeyRange {
            start_key: b"not-a-table-key".to_vec(),
            end_key: Vec::new(),
        },
    ]];
    assert_eq!(
        verify_table_ids_for_ranges(&invalid)
            .unwrap_err()
            .to_string(),
        "Incorrect keyRange is constrcuted"
    );

    let mixed = vec![vec![
        TableKeyRange {
            start_key: encode_row_key_with_handle(11, &RecordHandle::Int(1)),
            end_key: Vec::new(),
        },
        TableKeyRange {
            start_key: encode_row_key_with_handle(12, &RecordHandle::Int(1)),
            end_key: Vec::new(),
        },
    ]];
    assert_eq!(
        verify_table_ids_for_ranges(&mixed).unwrap_err().to_string(),
        "Using multi partition's ranges as single table's"
    );
}

/// Source support: prefix truncation from `TruncateIndexValue`.
#[test]
fn truncate_index_values_preserve_byte_and_character_domains() {
    let binary_column = TableColumn {
        id: 1,
        offset: 0,
        field_type: field(FieldTypeCode::Varchar).with_collation(Collation::Binary),
        primary_key: false,
        changing_field_type: None,
    };
    let utf8_column = TableColumn {
        field_type: field(FieldTypeCode::Varchar).with_collation(Collation::Utf8Mb4Bin),
        ..binary_column.clone()
    };
    let index_column = IndexColumn {
        offset: 0,
        length: 2,
        use_changing_type: false,
    };
    let mut binary = Datum::new_bytes_datum("你好".as_bytes());
    truncate_index_value(&mut binary, &index_column, &binary_column).unwrap();
    assert_eq!(binary.as_raw_bytes().unwrap(), &"你".as_bytes()[..2]);
    let mut utf8 = Datum::new_collation_string_datum("你好世界", Collation::Utf8Mb4Bin);
    truncate_index_value(&mut utf8, &index_column, &utf8_column).unwrap();
    assert_eq!(utf8.as_raw_bytes().unwrap(), "你好".as_bytes());

    // Go's own answer for these four bytes at prefix length 2, from
    // `generate_index_prefix_truncation.go`: one replacement rune for the
    // lone `0xf0`, then `(`. Asserting the bytes a `from_utf8_lossy` count
    // would produce instead would be asserting this crate against itself, and
    // that count is the one Go disagrees with elsewhere in the fixture.
    let invalid_utf8 = vec![0xf0, 0x28, 0x8c, 0x28];
    let mut invalid = Datum::new_bytes_datum(invalid_utf8.clone());
    truncate_index_value(&mut invalid, &index_column, &utf8_column).unwrap();
    assert_eq!(invalid.as_raw_bytes().unwrap(), &[0xef, 0xbf, 0xbd, 0x28]);
    // Go's rune branch always re-lands the value as a STRING, even when the
    // datum arrived as bytes, because the collation is what sorts the key.
    assert!(matches!(invalid, Datum::String(_)));
    let no_truncation = IndexColumn {
        length: 8,
        ..index_column
    };
    let mut preserved = Datum::new_bytes_datum(invalid_utf8.clone());
    truncate_index_value(&mut preserved, &no_truncation, &utf8_column).unwrap();
    assert_eq!(preserved.as_raw_bytes().unwrap(), invalid_utf8);

    // Go compares the exact charset spelling against "binary" and "ascii".
    // A case variant or unknown name therefore takes the rune path even
    // though the typed charset cache can resolve or fall back to binary.
    let one_rune = IndexColumn {
        length: 1,
        ..index_column
    };
    let input = "éx".as_bytes();
    let mut exact_binary = Datum::new_bytes_datum(input);
    truncate_index_value(&mut exact_binary, &one_rune, &binary_column).unwrap();
    assert_eq!(exact_binary.as_raw_bytes().unwrap(), &[0xc3]);

    for charset_name in ["BINARY", "unknown_charset"] {
        let column = TableColumn {
            field_type: binary_column
                .field_type
                .clone()
                .with_charset_name(charset_name),
            ..binary_column.clone()
        };
        let mut value = Datum::new_bytes_datum(input);
        truncate_index_value(&mut value, &one_rune, &column).unwrap();
        assert_eq!(value.as_raw_bytes().unwrap(), "é".as_bytes());
        assert!(matches!(value, Datum::String(_)));
    }
}

#[test]
fn restored_values_use_exact_collation_spelling() {
    for collation_name in ["UTF8MB4_BIN", "unknown_collation"] {
        let field_type = field(FieldTypeCode::Varchar).with_collation_name(collation_name);
        let table = TableInfo {
            columns: vec![TableColumn {
                id: 7,
                offset: 0,
                field_type: field_type.clone(),
                primary_key: false,
                changing_field_type: None,
            }],
            indices: Vec::new(),
            pk_is_handle: false,
            is_common_handle: true,
            common_handle_version: 1,
        };
        let index = IndexInfo {
            id: 9,
            columns: vec![IndexColumn {
                offset: 0,
                length: UNSPECIFIED_LENGTH,
                use_changing_type: false,
            }],
            unique: false,
            global: false,
            global_index_version: 0,
            primary: false,
        };
        let handle = common_handle(encode_key(&[Datum::Int(1)]).unwrap());
        let source = vec![0xff, 0xfe, b' '];
        let value = index_value(
            true,
            Some(&UTC),
            &table,
            &index,
            true,
            false,
            false,
            &[Datum::new_collation_string_datum(
                source.clone(),
                field_type.collation(),
            )],
            &handle,
            0,
            &[],
        )
        .unwrap();
        let restored = split_index_value(&value).unwrap().restored_values.unwrap();
        let decoded =
            decode_table_row_to_map(&restored, &BTreeMap::from([(7, field_type)]), Some(&UTC))
                .unwrap();
        assert_eq!(decoded[&7].as_raw_bytes().unwrap(), source);
    }
}

/// Source: `decodeRestoredValuesV5` rebuilds `_bin` padding with
/// `rowcodec.BytesFlag + codec.EncodeBytes`, not the compact value encoding.
#[test]
fn clustered_v1_bin_padding_restores_memcomparable_bytes() {
    let field_type = field(FieldTypeCode::Varchar).with_collation(Collation::Utf8Mb4Bin);
    let columns = [ColumnInfo {
        id: 1,
        is_pk_handle: false,
        virtual_generated: false,
        field_type,
    }];
    let indexed = encode_key(&[Datum::new_collation_string_datum(
        b"ab",
        Collation::Utf8Mb4Bin,
    )])
    .unwrap();
    let key = encode_index_seek_key(1, 1, &indexed);
    let mut restored = Vec::new();
    encode_row(None, &[1], &[Datum::UInt(2)], &tidb_rowcodec::RowChecksumPolicy::None, &mut restored).unwrap();
    let mut value = vec![0, INDEX_VERSION_FLAG, 1];
    value.extend_from_slice(&restored);

    let decoded = decode_index_kv(
        true,
        &key,
        &value,
        1,
        HandleStatus::NotNeeded,
        &columns,
    )
    .unwrap();
    let mut expected = vec![BYTES_FLAG];
    encode_bytes(&mut expected, b"ab  ");
    assert_eq!(decoded, [expected]);
}

#[test]
fn clustered_v1_zero_bin_padding_still_validates_the_terminal_group() {
    use tidb_tablecodec::{decode_index_kv_refs, TableIndexError, TableRowError};

    let columns = [ColumnInfo {
        id: 1,
        is_pk_handle: false,
        virtual_generated: false,
        field_type: field(FieldTypeCode::Varchar).with_collation(Collation::Utf8Mb4Bin),
    }];
    let mut encoded = vec![BYTES_FLAG];
    encode_bytes(&mut encoded, b"more than one group");
    let mut restored = Vec::new();
    encode_row(None, &[1], &[Datum::UInt(0)], &tidb_rowcodec::RowChecksumPolicy::None, &mut restored).unwrap();
    let mut value = vec![0, INDEX_VERSION_FLAG, 1];
    value.extend_from_slice(&restored);

    let key = encode_index_seek_key(1, 1, &encoded);
    let values =
        decode_index_kv_refs(true, &key, &value, 1, HandleStatus::NotNeeded, &columns).unwrap();
    assert_eq!(values[0].as_ref(), encoded);
    assert_eq!(values[0].as_ptr(), key[key.len() - encoded.len()..].as_ptr());

    let marker = encoded.len() - 1;
    for (offset, byte, message) in [
        (marker - 1, 1, "invalid padding byte"),
        (marker, 0, "invalid marker byte"),
    ] {
        let mut malformed = encoded.clone();
        malformed[offset] = byte;
        let key = encode_index_seek_key(1, 1, &malformed);
        assert!(matches!(
            decode_index_kv_refs(true, &key, &value, 1, HandleStatus::NotNeeded, &columns),
            Err(TableIndexError::Row(TableRowError::Codec(error))) if error.to_string().starts_with(message)
        ));
    }
}

/// Source: `decodeIndexKvGeneral` decodes a V0 common-handle segment through
/// `decodeHandleInIndexKey`, so a single integer datum becomes an IntHandle
/// before old-value re-encoding.
#[test]
fn extensible_v0_single_integer_common_handle_reencodes_as_varint() {
    let indexed = encode_key(&[Datum::Int(7)]).unwrap();
    let key = encode_index_seek_key(1, 1, &indexed);
    let handle = encode_key(&[Datum::Int(2022)]).unwrap();
    let mut value = vec![0, COMMON_HANDLE_FLAG];
    value.extend_from_slice(&(handle.len() as u16).to_be_bytes());
    value.extend_from_slice(&handle);
    let columns = [ColumnInfo {
        id: 1,
        is_pk_handle: false,
        virtual_generated: false,
        field_type: field(FieldTypeCode::LongLong),
    }];

    let decoded = decode_index_kv(
        true,
        &key,
        &value,
        1,
        HandleStatus::Default,
        &columns,
    )
    .unwrap();
    assert_eq!(decoded[1], tidb_codec::encode_value(&[Datum::Int(2022)]).unwrap());
}

/// Source support: V1 uniqueness is carried only by a common handle.
#[test]
fn clustered_v1_uniqueness_requires_common_handle() {
    assert!(!index_kv_is_unique(&[0, INDEX_VERSION_FLAG, 1]));

    let mut v1_common_handle = vec![0, INDEX_VERSION_FLAG, 1, COMMON_HANDLE_FLAG];
    let common = encode_key(&[Datum::Int(123)]).unwrap();
    v1_common_handle.extend_from_slice(&(common.len() as u16).to_be_bytes());
    v1_common_handle.extend_from_slice(&common);
    assert!(index_kv_is_unique(&v1_common_handle));
}

/// Source support: `model.GetIdxChangingFieldType` selects the concurrent-DDL
/// type when deciding whether clustered V1 restored data is required.
#[test]
fn clustered_v1_uses_changing_index_field_type() {
    let table = TableInfo {
        columns: vec![TableColumn {
            id: 7,
            offset: 0,
            field_type: field(FieldTypeCode::LongLong),
            primary_key: false,
            changing_field_type: Some(
                field(FieldTypeCode::Varchar).with_collation(Collation::Utf8Mb4GeneralCi),
            ),
        }],
        indices: Vec::new(),
        pk_is_handle: false,
        is_common_handle: true,
        common_handle_version: 1,
    };
    let mut index = IndexInfo {
        id: 9,
        columns: vec![IndexColumn {
            offset: 0,
            length: UNSPECIFIED_LENGTH,
            use_changing_type: true,
        }],
        unique: false,
        global: false,
        global_index_version: 0,
        primary: false,
    };
    let handle = common_handle(encode_key(&[Datum::Int(1)]).unwrap());
    let value = index_value(
        true,
        Some(&UTC),
        &table,
        &index,
        true,
        false,
        false,
        &[Datum::new_collation_string_datum(
            "value",
            Collation::Utf8Mb4GeneralCi,
        )],
        &handle,
        0,
        &[],
    )
    .unwrap();
    let restored = split_index_value(&value).unwrap().restored_values.unwrap();
    assert_eq!(
        decode_table_row_to_map(
            &restored,
            &BTreeMap::from([(
                7,
                field(FieldTypeCode::Varchar).with_collation(Collation::Utf8Mb4GeneralCi),
            )]),
            Some(&UTC),
        )
        .unwrap()[&7]
            .as_raw_bytes()
            .unwrap(),
        b"value"
    );

    index.columns[0].use_changing_type = false;
    let value = index_value(
        true,
        Some(&UTC),
        &table,
        &index,
        true,
        false,
        false,
        &[Datum::new_bytes_datum(b"value")],
        &handle,
        0,
        &[],
    )
    .unwrap();
    assert!(split_index_value(&value).unwrap().restored_values.is_none());
}

/// Source support: temporary-index untouched suffix.
#[test]
fn temporary_index_untouched_suffix_is_exact() {
    assert!(temp_index_value_is_untouched(&[
        0,
        UNCOMMITTED_INDEX_KV_FLAG
    ]));
    assert!(!temp_index_value_is_untouched(&[]));
}

/// Source support: legacy integer handle raw bytes.
#[test]
fn unique_index_handle_raw_bytes_round_trip_signed_domain() {
    for value in [i64::MIN, -1, 0, 1, 256, i64::MAX] {
        let encoded = encode_handle_in_unique_index_value(&int_handle(value), false);
        assert_eq!(
            decode_handle_in_index_value(&encoded)
                .unwrap()
                .unwrap()
                .int_value(),
            Some(value)
        );
    }
}

/// Source behavior: `DecodeHandleInIndexValue` returns nil when an extensible
/// value has no handle segment, and preserves a partition segment by wrapping
/// that nil handle.
#[test]
fn extensible_index_value_preserves_missing_handle() {
    assert!(decode_handle_in_index_value(&[0; 10]).unwrap().is_none());

    let mut encoded = vec![0, PARTITION_ID_FLAG];
    encode_int(&mut encoded, 42);
    let handle = decode_handle_in_index_value(&encoded).unwrap().unwrap();
    let Handle::Partition(partition) = handle else {
        panic!("expected partition handle");
    };
    assert_eq!(partition.partition_id(), 42);
    assert!(std::panic::catch_unwind(|| partition.inner()).is_err());
}

/// Source support: new row decoder can still consume explicitly constructed
/// rowcodec data through the tablecodec portal.
#[test]
fn new_row_portal_is_rowcodec_compatible() {
    let mut encoded = Vec::new();
    encode_row(Some(&UTC), &[1], &[Datum::Int(7)], &tidb_rowcodec::RowChecksumPolicy::None, &mut encoded).unwrap();
    assert_eq!(
        decode_table_row_to_map(
            &encoded,
            &BTreeMap::from([(1, field(FieldTypeCode::LongLong))]),
            Some(&UTC),
        )
        .unwrap(),
        BTreeMap::from([(1, Datum::Int(7))])
    );
}

#[test]
fn owned_table_row_retains_large_string_payloads() {
    use tidb_tablecodec::decode_owned_table_row_to_map;

    let columns = BTreeMap::from([
        (1, field(FieldTypeCode::Blob).with_collation(Collation::Utf8Mb4Bin)),
        (2, field(FieldTypeCode::Varchar).with_collation(Collation::Utf8Mb4Bin)),
        (3, field(FieldTypeCode::Varchar)),
        (4, field(FieldTypeCode::LongLong)),
        (5, field(FieldTypeCode::LongLong)),
        (6, field(FieldTypeCode::LongLong)),
    ]);
    let values = [
        Datum::Bytes(vec![0xff; 65_536]),
        Datum::Bytes(vec![0x82; 8192]),
        Datum::Bytes(b"abc".to_vec()),
        Datum::Int(-42),
        Datum::Null,
    ];
    for new_format in [false, true] {
        let row = encode_table_row(Some(&UTC), &values, &[1, 2, 3, 4, 5], new_format, None)
            .unwrap();
        let backing = row.as_ptr().addr()..row.as_ptr().addr() + row.len();
        let expected = decode_table_row_to_map(&row, &columns, Some(&UTC)).unwrap();
        let decoded = decode_owned_table_row_to_map(row, &columns, Some(&UTC)).unwrap();

        assert_eq!(decoded, expected);
        assert_eq!(decoded[&5], Datum::Null);
        assert!(!decoded.contains_key(&6));
        for id in [1, 2] {
            let bytes = decoded[&id].as_raw_bytes().unwrap();
            assert!(backing.contains(&bytes.as_ptr().addr()));
            assert!(bytes.as_ptr().addr() + bytes.len() <= backing.end);
            assert_eq!(decoded[&id].collation(), Some(Collation::Utf8Mb4Bin));
        }
        let short = decoded[&3].as_raw_bytes().unwrap();
        assert!(!backing.contains(&short.as_ptr().addr()));
    }
}

#[test]
fn owned_table_row_retains_large_json_and_vector_payloads() {
    use tidb_datatype::{BinaryJSON, VectorFloat32};
    use tidb_tablecodec::decode_owned_table_row_to_map;

    let columns = BTreeMap::from([
        (1, field(FieldTypeCode::Json)),
        (2, field(FieldTypeCode::VectorFloat32)),
    ]);
    let json = BinaryJSON::parse(&format!(r#"{{"a":["{}"]}}"#, "中α".repeat(2048))).unwrap();
    let vector = VectorFloat32::must_create((0..4096).map(|i| i as f32 * 0.25).collect::<Vec<_>>());
    let values = [Datum::Json(json), Datum::VectorFloat32(vector)];

    for new_format in [false, true] {
        let row = encode_table_row(Some(&UTC), &values, &[1, 2], new_format, None).unwrap();
        let backing = row.as_ptr().addr()..row.as_ptr().addr() + row.len();
        let expected = decode_table_row_to_map(&row, &columns, Some(&UTC)).unwrap();
        let decoded = decode_owned_table_row_to_map(row, &columns, Some(&UTC)).unwrap();

        assert_eq!(decoded, expected);
        let Datum::Json(json) = &decoded[&1] else {
            panic!("expected JSON column");
        };
        assert!(backing.contains(&json.value().as_ptr().addr()));
        assert!(json.value().as_ptr().addr() + json.value().len() <= backing.end);
        assert_eq!(json.element_depth().unwrap(), 3);
        let Datum::VectorFloat32(vector) = &decoded[&2] else {
            panic!("expected vector column");
        };
        let mut copy = vector.clone();
        copy.elements_mut()[0] = 42.0;
        assert_eq!(vector.elements()[0], 0.0);
        assert_eq!(copy.elements()[0], 42.0);
    }
}

#[test]
fn owned_table_row_preserves_validation_for_large_values() {
    use tidb_datatype::{BinaryJSON, VectorFloat32, JSON_TYPE_CODE_STRING};
    use tidb_tablecodec::decode_owned_table_row_to_map;

    let json_column = BTreeMap::from([(1, field(FieldTypeCode::Json))]);
    // The varint encodes 2048. The declared length is valid, but the UTF-8 is not.
    let mut value = vec![0x80, 0x10];
    value.resize(2050, 0xff);
    let json = Datum::Json(BinaryJSON::from_encoded_parts(JSON_TYPE_CODE_STRING, value));
    let vector_column = BTreeMap::from([(1, field(FieldTypeCode::VectorFloat32))]);
    let vector = VectorFloat32::must_create(vec![0.0; 1024]);
    let vector_len = vector.serialized_size();
    let vector = Datum::VectorFloat32(vector);

    for new_format in [false, true] {
        let row = encode_table_row(Some(&UTC), &[json.clone()], &[1], new_format, None).unwrap();
        let expected = decode_table_row_to_map(&row, &json_column, Some(&UTC));
        let decoded = decode_owned_table_row_to_map(row, &json_column, Some(&UTC));
        if new_format {
            let decoded = decoded.unwrap();
            assert_eq!(decoded, expected.unwrap());
            let Datum::Json(value) = &decoded[&1] else {
                panic!("expected JSON column");
            };
            assert!(value.element_depth().is_err());
        } else {
            assert_eq!(decoded.unwrap_err().to_string(), expected.unwrap_err().to_string());
        }

        let mut row = encode_table_row(Some(&UTC), &[vector.clone()], &[1], new_format, None)
            .unwrap();
        let header = row.len() - vector_len;
        row[header..header + 4].copy_from_slice(&u32::MAX.to_le_bytes());
        let expected = decode_table_row_to_map(&row, &vector_column, Some(&UTC)).unwrap_err();
        let decoded = decode_owned_table_row_to_map(row, &vector_column, Some(&UTC)).unwrap_err();
        assert_eq!(decoded.to_string(), expected.to_string());
    }
}

/// Source support: both `DecodeRowWithMap` variants preserve caller-owned
/// entries and overwrite decoded requested columns.
#[test]
fn row_portals_decode_into_existing_maps() {
    let columns = BTreeMap::from([(1, field(FieldTypeCode::LongLong))]);
    let mut existing = BTreeMap::from([(1, Datum::Int(-1)), (99, Datum::Int(99))]);
    let old = encode_old_table_row(Some(&UTC), &[Datum::Int(7)], &[1]).unwrap();
    decode_table_row_into_map(&old, &columns, Some(&UTC), &mut existing).unwrap();
    assert_eq!(
        existing,
        BTreeMap::from([(1, Datum::Int(7)), (99, Datum::Int(99))])
    );

    let mut new = Vec::new();
    encode_row(Some(&UTC), &[1], &[Datum::Int(8)], &tidb_rowcodec::RowChecksumPolicy::None, &mut new).unwrap();
    decode_table_row_into_map(&new, &columns, Some(&UTC), &mut existing).unwrap();
    assert_eq!(
        existing,
        BTreeMap::from([(1, Datum::Int(8)), (99, Datum::Int(99))])
    );
}

#[test]
fn legacy_row_update_reuses_a_wide_string_after_validation() {
    let field_type = field(FieldTypeCode::Varchar);
    let mut columns = BTreeMap::from([(1, field_type.clone())]);
    let mut output = BTreeMap::from([(99, Datum::Int(99))]);
    let first = encode_old_table_row(None, &[Datum::Bytes(vec![0xff; 4096])], &[1]).unwrap();
    decode_table_row_into_map(&first, &columns, None, &mut output).unwrap();
    let payload_ptr = output[&1].as_raw_bytes().unwrap().as_ptr();

    columns.insert(1, field_type.with_collation(Collation::Utf8Mb4Bin));
    let mut second = vec![tidb_codec::INT_FLAG];
    tidb_codec::encode_int(&mut second, 1);
    second.push(tidb_codec::COMPACT_BYTES_FLAG);
    let bytes = vec![0x80; 4096];
    tidb_codec::encode_compact_bytes(&mut second, &bytes);
    decode_table_row_into_map(&second, &columns, None, &mut output).unwrap();
    assert_eq!(output[&1].as_raw_bytes().unwrap().as_ptr(), payload_ptr);
    assert_eq!(output[&1].as_raw_bytes().unwrap(), bytes);
    assert_eq!(output[&1].collation(), Some(Collation::Utf8Mb4Bin));
    assert_eq!(output[&99], Datum::Int(99));

    second.pop();
    assert!(decode_table_row_into_map(&second, &columns, None, &mut output).is_err());
    assert_eq!(output[&1].as_raw_bytes().unwrap().as_ptr(), payload_ptr);
    assert_eq!(output[&1].as_raw_bytes().unwrap(), bytes);
}

/// Source: `DecodeRowToDatumMap` calls `rowcodec.IsNewFormat` before either
/// old/new row decoder sees the input.
#[test]
#[should_panic]
fn row_portal_panics_on_empty_input_like_go() {
    let _ = decode_table_row_to_map(&[], &BTreeMap::new(), Some(&UTC));
}

/// Source: `UnflattenDatums` ranges over datums and indexes field types. Extra
/// field types are ignored; too few field types panic.
#[test]
fn unflatten_datums_ignores_unused_field_types() {
    let mut values = [Datum::Int(1)];
    unflatten_datums(
        &mut values,
        &[
            field(FieldTypeCode::LongLong),
            field(FieldTypeCode::Varchar),
        ],
        Some(&UTC),
    )
    .unwrap();
    assert_eq!(values, [Datum::Int(1)]);
}

#[test]
#[should_panic]
fn unflatten_datums_panics_when_field_types_are_short_like_go() {
    let mut values = [Datum::Int(1)];
    let _ = unflatten_datums(&mut values, &[], Some(&UTC));
}

/// Source support: `DecodeHandleToDatumMap` does not decode common-handle
/// columns the caller did not request. Canonical `CommonHandle` construction
/// eliminates malformed encoded handles before they can reach tablecodec.
#[test]
fn unused_common_handle_columns_are_not_decoded() {
    let mut row = BTreeMap::new();
    let handle = common_handle(encode_key(&[Datum::Int(7)]).unwrap());
    tidb_tablecodec::decode_handle_to_datum_map(
        Some(&handle),
        &[1],
        &BTreeMap::new(),
        Some(&UTC),
        &mut row,
    )
    .unwrap();
    assert!(row.is_empty());
}

/// Source support: old-row value boundaries are independently cuttable.
#[test]
fn old_row_value_boundaries_are_exact() {
    let encoded = encode_old_table_row(Some(&UTC), &[Datum::Int(1)], &[9]).unwrap();
    let (column, remaining) = cut_one(&encoded).unwrap();
    assert_eq!(decode_one(column).unwrap().1, Datum::Int(9));
    assert_eq!(decode_one(remaining).unwrap().1, Datum::Int(1));
}

/// Source support: `unflatten` leaves SQL NULL unchanged for every type.
#[test]
fn unflatten_null_is_type_independent() {
    for code in [
        FieldTypeCode::LongLong,
        FieldTypeCode::Timestamp,
        FieldTypeCode::Duration,
        FieldTypeCode::Enum,
        FieldTypeCode::Set,
        FieldTypeCode::Bit,
    ] {
        assert_eq!(
            unflatten_datum(Datum::Null, &field(code), Some(&UTC)).unwrap(),
            Datum::Null
        );
    }
}

/// Source support: `flatten` uses Go's strict binary-literal conversion
/// context, so a non-zero payload wider than uint64 is an error.
#[test]
fn flatten_rejects_truncated_binary_literals() {
    let too_wide = Datum::BinaryLiteral(BinaryLiteral::from(vec![1; 9]));
    assert_eq!(
        encode_value(Some(&UTC), &too_wide)
            .unwrap_err()
            .to_string(),
        "invalid binary literal exceeds uint64 datum"
    );
    let row = [Datum::Raw(vec![1]), too_wide];
    assert_eq!(
        encode_old_table_row(Some(&UTC), &row, &[1, 2])
            .unwrap_err()
            .to_string(),
        "invalid binary literal exceeds uint64 datum"
    );
}

#[test]
fn encode_flat_byte_values_preserves_non_utf8_payload() {
    let raw = [0xff, 0, b'a'];
    let expected = [tidb_codec::COMPACT_BYTES_FLAG, 6, 0xff, 0, b'a'];
    for value in [
        Datum::Bytes(raw.to_vec()),
        Datum::new_collation_string_datum(raw, Collation::Binary),
    ] {
        assert_eq!(encode_value(None, &value).unwrap(), expected);
        assert_eq!(encode_value(Some(&UTC), &value).unwrap(), expected);
    }
}

#[test]
fn non_unique_int_index_key_matches_go_gen_index_key() {
    use tidb_tablecodec::table_key::non_unique_index_value;
    use tidb_tablecodec::table_key::hex;
    use tidb_tablecodec::table_key::encode_non_unique_index_key;

    // Byte fixtures from Go `tablecodec.GenIndexKey`'s non-unique int-handle
    // composition (`EncodeIndexSeekKey(tableID, idxID, EncodeKey(values...) +
    // IntHandleFlag + EncodeInt(handle))`): t + memcomp(tableID) + _i +
    // memcomp(idxID) + INT_FLAG + memcomp(k) + INT_FLAG + memcomp(handle).
    let cases: &[(i64, i64, i64, i64, &str)] = &[
        (
            100,
            1,
            42,
            7,
            "7480000000000000645f69800000000000000103800000000000002a038000000000000007",
        ),
        (
            100,
            1,
            -5,
            1,
            "7480000000000000645f698000000000000001037ffffffffffffffb038000000000000001",
        ),
        (
            256,
            2,
            0,
            9_223_372_036_854_775_807,
            "7480000000000001005f69800000000000000203800000000000000003ffffffffffffffff",
        ),
        (
            100,
            1,
            42,
            -3,
            "7480000000000000645f69800000000000000103800000000000002a037ffffffffffffffd",
        ),
    ];
    for &(table_id, index_id, k, handle, expected) in cases {
        let key = encode_non_unique_index_key(table_id, index_id, &[Datum::new_int(k)], handle)
            .expect("integer index key encodes");
        assert_eq!(
            hex(&key),
            expected,
            "table={table_id} idx={index_id} k={k} handle={handle}",
        );
    }

    // Go `genIndexValueVersion0` emits a single '0' (0x30) for a non-unique
    // integer-handle index with no restored data — confirmed against real
    // GenIndexValuePortal for several (k, handle) pairs, all yielding 0x30.
    assert_eq!(non_unique_index_value(), vec![0x30]);
}

#[test]
fn common_row_key_in_caller_buffer_matches_owned_encoding() {
    let mut scratch = [0xcc; 384];
    for length in [0, 1, 8, 9, 96, 373] {
        let handle = vec![0xff; length];
        let expected = encode_row_key_with_handle(-42, &RecordHandle::Common(handle.clone()));
        let key = encode_common_row_key_into(-42, &handle, &mut scratch).unwrap();
        assert_eq!(key, expected);
        assert_eq!(gen_table_record_prefix(-42), expected[..11]);
        assert_eq!(&expected[11..11 + length], handle);
        assert!(expected[11 + length..].iter().all(|byte| *byte == 0));
    }
    let before = scratch;
    assert!(encode_common_row_key_into(-42, &[0xff; 374], &mut scratch).is_none());
    assert_eq!(scratch, before);
}
