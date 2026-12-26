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

//! Go `pkg/ddl/index_merge_tmp_test.go` (b0a5f4353f).

use super::*;
use tidb_kv::storage::{MemTableStorage, TableStorage};
use tidb_model::{ColumnInfo, GoShared, IndexColumn, IndexInfo};
use tidb_tablecodec::{encode_handle_in_unique_index_value, TempIndexValueElem};

fn temp_insert(handle: i64) -> TempIndexValueElem {
    TempIndexValueElem {
        value: unique_value(handle),
        handle: None,
        key_version: tidb_tablecodec::TEMP_INDEX_KEY_TYPE_BACKFILL,
        delete: false,
        distinct: true,
        global: false,
    }
}

fn temp_delete(handle: i64) -> TempIndexValueElem {
    TempIndexValueElem {
        value: Vec::new(),
        handle: Some(tidb_kv::IntHandle::new(handle).into()),
        delete: true,
        ..temp_insert(handle)
    }
}

fn unique_value(handle: i64) -> Vec<u8> {
    encode_handle_in_unique_index_value(&tidb_kv::IntHandle::new(handle).into(), false)
}

/// Go `TestMergeTempIndexWorkerRetiresSkippedHistory`: a processed temporary
/// key is removed even when its operations change nothing, and one key's
/// whole history is merged together past the batch limit.
#[test]
fn test_merge_temp_index_worker_retires_skipped_history() {
    for (name, normal_handle, history, want_added) in [
        ("skipped_delete", 2, vec![temp_delete(1)], 0),
        ("skipped_insert", 2, vec![temp_insert(2)], 0),
        ("skipped_multi_handle_history", 2, vec![temp_insert(1), temp_delete(1), temp_insert(2)], 0),
        ("replayed_multi_handle_history", 1, vec![temp_insert(1), temp_delete(1), temp_insert(2)], 2),
    ] {
        let column = tidb_table::column::Column::new(GoShared::new(ColumnInfo {
            id: 1,
            field_type: tidb_datatype::FieldType::new(tidb_datatype::FieldTypeCode::LongLong),
            ..ColumnInfo::default()
        }));
        let mut table = TableCommon::with_collation(1, vec![column], false);
        table.add_index(
            tidb_table::tables::Index {
                info: GoShared::new(IndexInfo {
                    id: 1,
                    name: tidb_ast::CiString::new("idx"),
                    unique: true,
                    columns: vec![IndexColumn {
                        length: tidb_datatype::UNSPECIFIED_LENGTH,
                        ..IndexColumn::default()
                    }]
                    .into(),
                    ..IndexInfo::default()
                }),
                column_offsets: vec![0],
                clustered_primary: false,
            },
            false,
        );
        let store = MemTableStorage::new();
        let normal_key = tidb_tablecodec::table_key::encode_index_seek_key(1, 1, b"\x03\x80\0\0\0\0\0\0\x0a");
        let mut temp_key = normal_key.clone();
        tidb_tablecodec::index_key_to_temp_index_key(&mut temp_key).unwrap();
        let mut temp_value = Vec::new();
        for element in &history {
            element.encode(&mut temp_value).unwrap();
        }
        // Handle 2 owns the live row. A delete for handle 1 must preserve its
        // normal index entry, but must still retire the temporary history.
        let row_key = table.record_key_of(1, &TableHandle::Int(2));
        for (key, value) in
            [(&row_key, vec![1]), (&normal_key, unique_value(normal_handle)), (&temp_key, temp_value)]
        {
            store.set(Key::from_bytes(key.clone()), value).unwrap();
        }
        let mut end = temp_key.clone();
        end.push(u8::MAX);

        let batch = table.merge_temp_index_batch(&store, 1, 1, &temp_key, &end, 1).unwrap();
        assert!(!batch.done, "{name}");
        assert_eq!(batch.next_key, key_next(&temp_key), "{name}");
        assert_eq!(batch.added, want_added, "{name}");
        assert_eq!(store.get(&Key::from_bytes(normal_key)).unwrap(), unique_value(2), "{name}");
        assert_eq!(store.get(&Key::from_bytes(row_key)).unwrap(), [1], "{name}");
        assert!(
            matches!(store.get(&Key::from_bytes(temp_key)), Err(tidb_kv::storage::StorageError::NotFound)),
            "{name}: processed temporary index history must be removed"
        );

        let batch = table.merge_temp_index_batch(&store, 1, 1, &batch.next_key, &end, 1).unwrap();
        assert!(batch.done, "{name}");
        assert_eq!(batch.added, 0, "{name}");
    }
}
