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
use std::sync::atomic::{AtomicUsize, Ordering};
use tidb_kv::storage::{MemTableStorage, StorageError, StorageIterator, TableStorage};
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

/// A table of integer columns with one index over each, unique as `unique`
/// says; column and index ids start at 1.
fn int_table(unique: &[bool]) -> TableCommon {
    let columns = (1..=unique.len() as i64)
        .map(|id| {
            tidb_table::column::Column::new(GoShared::new(ColumnInfo {
                id,
                offset: id - 1,
                state: tidb_model::SchemaState::PUBLIC,
                field_type: tidb_datatype::FieldType::new(tidb_datatype::FieldTypeCode::LongLong),
                ..ColumnInfo::default()
            }))
        })
        .collect();
    let mut table = TableCommon::with_collation(1, columns, false);
    for (offset, &unique) in unique.iter().enumerate() {
        table.add_index(
            tidb_table::tables::Index {
                info: GoShared::new(IndexInfo {
                    id: offset as i64 + 1,
                    name: tidb_ast::CiString::new("idx"),
                    unique,
                    columns: vec![IndexColumn {
                        offset: offset as i64,
                        length: tidb_datatype::UNSPECIFIED_LENGTH,
                        ..IndexColumn::default()
                    }]
                    .into(),
                    ..IndexInfo::default()
                }),
                column_offsets: vec![offset],
                clustered_primary: false,
            },
            false,
        );
    }
    table
}

/// A store that counts the requests a cluster would send for its reads.
#[derive(Debug, Default)]
struct CountingStorage {
    inner: MemTableStorage,
    gets: AtomicUsize,
    batch_gets: AtomicUsize,
    scans: AtomicUsize,
}

impl CountingStorage {
    /// The point reads, batch reads and scans since the last call.
    fn take_requests(&self) -> (usize, usize, usize) {
        let take = |count: &AtomicUsize| count.swap(0, Ordering::SeqCst);
        (take(&self.gets), take(&self.batch_gets), take(&self.scans))
    }
}

impl TableStorage for CountingStorage {
    fn get(&self, key: &Key) -> Result<Vec<u8>, StorageError> {
        self.gets.fetch_add(1, Ordering::SeqCst);
        self.inner.get(key)
    }
    fn batch_get(&self, keys: &[Key]) -> Result<HashMap<Key, Vec<u8>>, StorageError> {
        self.batch_gets.fetch_add(1, Ordering::SeqCst);
        self.inner.batch_get(keys)
    }
    fn set(&self, key: Key, value: Vec<u8>) -> Result<(), StorageError> {
        self.inner.set(key, value)
    }
    fn delete(&self, key: Key) -> Result<(), StorageError> {
        self.inner.delete(key)
    }
    fn iter(&self, start: Option<&Key>, end: Option<&Key>) -> Result<Box<dyn StorageIterator>, StorageError> {
        self.scans.fetch_add(1, Ordering::SeqCst);
        self.inner.iter(start, end)
    }
    fn key_count(&self) -> usize {
        self.inner.key_count()
    }
    fn clear(&self) {
        self.inner.clear();
    }
    fn clone_box(&self) -> Box<dyn TableStorage> {
        self.inner.clone_box()
    }
}

/// Go `addIndexTxnWorker.BackfillData` scans a batch's rows once for all its
/// indexes and reads the unique keys in one request; its batch holds
/// `batchCnt` records, one for each row and index.
#[test]
fn a_backfill_batch_scans_once_and_reads_its_unique_keys_together() {
    let mut table = int_table(&[true, false, true]);
    let store = CountingStorage::default();
    let zone = tidb_datatype::SessionTimeZone::utc();
    let context = tidb_tblctx::StaticMutateContext::for_reorg_meta(0, zone.clone());
    let decode = RowDecodeContext::for_query(&context);
    let config = tidb_tblctx::RowEncodingConfig { is_row_level_checksum_enabled: false, row_format_v2: true };
    let put = |table: &TableCommon, handle: i64, values: [i64; 3]| {
        let row = values.map(tidb_datatype::Datum::Int);
        let handle = TableHandle::Int(handle);
        let value = table.encode_row_value(&row, &zone, config, &handle).unwrap();
        store.set(Key::from_bytes(table.record_key_of(1, &handle)), value).unwrap();
    };
    for handle in 1..=8 {
        put(&table, handle, [handle, 7, -handle]);
    }
    let start = tidb_tablecodec::table_key::gen_table_record_prefix(1);
    let end = Key::from_bytes(start.clone()).prefix_next().into_bytes();
    store.take_requests();

    // Seven records are three rows of three.
    let batch = table.backfill_index_batch(&store, &[1, 2, 3], 1, &start, &end, 7, &decode).unwrap();
    assert_eq!(store.take_requests(), (0, 1, 1));
    assert_eq!((batch.scanned, batch.added, batch.done, batch.locks.len()), (9, 9, false, 3));
    assert_eq!(batch.next_key, Key::from(table.record_key_of(1, &TableHandle::Int(3)).as_slice()).next().into_bytes());

    // The unique entries of the first three rows are there already.
    let batch = table.backfill_index_batch(&store, &[1, 2, 3], 1, &start, &end, 100, &decode).unwrap();
    assert_eq!(store.take_requests(), (0, 1, 1));
    assert_eq!((batch.scanned, batch.added, batch.done, batch.locks.len()), (24, 18, true, 8));

    // Another row's key is a duplicate, whether the index or the batch has it.
    for (values, key) in [([3, 7, 9], "'3' for key"), ([100, 7, 100], "'100' for key")] {
        put(&table, 9, values);
        put(&table, 10, [101, 7, 100]);
        let error = table.backfill_index_batch(&store, &[1, 2, 3], 1, &start, &end, 100, &decode).unwrap_err();
        let error = index_backfill_error(error);
        assert_eq!(error.code, 1062);
        assert!(error.message.contains(key), "{}", error.message);
    }
}

/// Go `batchCheckTemporaryUniqueKey` reads the original keys of a batch in
/// one request.
#[test]
fn a_temporary_index_merge_reads_the_original_keys_together() {
    let mut table = int_table(&[true]);
    let store = CountingStorage::default();
    let mut keys = Vec::new();
    for handle in 1..=8 {
        let normal_key =
            tidb_tablecodec::table_key::encode_index_seek_key(1, 1, &[b"\x03\x80\0\0\0\0\0\0".as_slice(), &[handle]].concat());
        let mut temp_key = normal_key.clone();
        tidb_tablecodec::index_key_to_temp_index_key(&mut temp_key).unwrap();
        let mut temp_value = Vec::new();
        temp_insert(handle.into()).encode(&mut temp_value).unwrap();
        store.set(Key::from_bytes(temp_key.clone()), temp_value).unwrap();
        keys.push((normal_key, temp_key));
    }
    let batch = table.merge_temp_index_batch(&store, 1, 1, &keys[0].1, &Key::from(keys[7].1.as_slice()).next().into_bytes(), 100).unwrap();
    assert_eq!(store.take_requests(), (0, 1, 1));
    assert_eq!((batch.scanned, batch.added), (8, 8));
    for (handle, (normal_key, _)) in keys.into_iter().enumerate() {
        assert_eq!(store.get(&Key::from_bytes(normal_key)).unwrap(), unique_value(handle as i64 + 1));
    }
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
        let mut table = int_table(&[true]);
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
        assert_eq!(batch.next_key, Key::from(temp_key.as_slice()).next().into_bytes(), "{name}");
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
