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

//! Go `pkg/table/tables/index_test.go`'s
//! `TestUniqueIndexMergeDeleteMarkerSameHandle` and `pkg/executor`'s
//! `TestPrefetchUniqueIndicesWithRetainedTempPuts` (b0a5f4353f). Each
//! scenario writes one unique key `v` through indexes in different backfill
//! states, as sessions on different schema versions do.

use super::*;
use crate::column::Column;
use tidb_datatype::{FieldType, FieldTypeCode};
use tidb_kv::storage::MemTableStorage;
use tidb_model::{BackfillState, ColumnInfo, GoShared, IndexColumn, IndexInfo, SchemaState};

const D: u8 = TEMP_INDEX_KEY_TYPE_DELETE;
const B: u8 = TEMP_INDEX_KEY_TYPE_BACKFILL;
const M: u8 = TEMP_INDEX_KEY_TYPE_MERGE;

const TABLE_ID: i64 = 1;
const VALUE: i64 = 1;
const OTHER_VALUE: i64 = 2;

struct Fixture {
    table: TableCommon,
    store: MemTableStorage,
}

/// The key's owner a write reports, or `None` when it succeeds.
type Duplicate = Option<i64>;

fn int_handle(handle: &Handle) -> i64 {
    handle.int_value().expect("an integer handle")
}

impl Fixture {
    /// `create table t (id int primary key, b int, unique key idx(b))`.
    fn new() -> Self {
        let columns = (1..=2)
            .map(|id| {
                Column::new(GoShared::new(ColumnInfo {
                    id,
                    field_type: FieldType::new(FieldTypeCode::LongLong),
                    ..ColumnInfo::default()
                }))
            })
            .collect();
        let mut table = TableCommon::with_collation(TABLE_ID, columns, false);
        table.set_name("t");
        table.set_pk_handle_offset(0);
        Self { table, store: MemTableStorage::new() }
    }

    fn index(state: SchemaState, backfill_state: BackfillState) -> NonPublicIndex {
        NonPublicIndex {
            index: super::super::Index {
                info: GoShared::new(IndexInfo {
                    id: 1,
                    name: tidb_ast::CiString::new("idx"),
                    unique: true,
                    columns: vec![IndexColumn {
                        offset: 1,
                        length: tidb_datatype::UNSPECIFIED_LENGTH,
                        ..IndexColumn::default()
                    }]
                    .into(),
                    state,
                    backfill_state,
                    ..IndexInfo::default()
                }),
                column_offsets: vec![1],
                clustered_primary: false,
            },
            state,
            backfill_state,
        }
    }

    fn create(&self, index: &NonPublicIndex, value: i64, handle: i64) -> Duplicate {
        let zone = SessionTimeZone::utc();
        let written = self.table.create_nonpublic_index_entries(
            &self.store,
            index,
            &[Datum::Int(handle), Datum::Int(value)],
            &TableHandle::Int(handle),
            TABLE_ID,
            &zone,
            None,
            false,
            false,
            false,
        );
        match written {
            Ok(()) => None,
            Err(KvTableError::Mysql(error)) if error.equal(&tidb_kv::kv_errors::ERR_KEY_EXISTS) => {
                let (key, version) = index.check_key(self.normal_key(value)).unwrap();
                let owner = self.table.fetch_duplicated_handle(&self.store, &key, version).unwrap();
                Some(int_handle(&owner.expect("the duplicate's owner")))
            }
            Err(error) => panic!("{error:?}"),
        }
    }

    fn delete(&self, index: &NonPublicIndex, value: i64, handle: i64) {
        self.table
            .remove_nonpublic_index_entries(
                &self.store,
                index,
                &[Datum::Int(handle), Datum::Int(value)],
                &TableHandle::Int(handle),
                TABLE_ID,
                &SessionTimeZone::utc(),
                None,
            )
            .unwrap();
    }

    fn normal_key(&self, value: i64) -> Vec<u8> {
        let index = Self::index(SchemaState::WRITE_REORGANIZATION, BackfillState::MERGING);
        self.table
            .index_keys_for_row(
                &index.index,
                &[Datum::Int(0), Datum::Int(value)],
                &TableHandle::Int(0),
                TABLE_ID,
                &SessionTimeZone::utc(),
            )
            .unwrap()
            .remove(0)
            .0
    }

    fn temp_key(&self, value: i64) -> Vec<u8> {
        let mut key = self.normal_key(value);
        index_key_to_temp_index_key(&mut key).unwrap();
        key
    }

    fn set(&self, key: Vec<u8>, value: Vec<u8>) {
        self.store.set(Key::from_bytes(key), value).unwrap();
    }

    /// The row of `handle` exists.
    fn add_row(&self, handle: i64) {
        let encoded = tidb_kv::Handle::from(tidb_kv::IntHandle::new(handle)).encoded();
        self.set(tidb_tablecodec::table_key::encode_row_key(TABLE_ID, &encoded), vec![1]);
    }

    /// Go `FetchDuplicatedHandleForTempIndexKey` for `VALUE`.
    fn owner(&self, reader: u8) -> (Duplicate, Vec<u8>) {
        let (handle, raw) = self
            .table
            .fetch_duplicated_handle_for_temp_index_key(&self.store, &self.temp_key(VALUE), reader)
            .unwrap();
        (handle.as_ref().map(int_handle), raw.unwrap_or_default())
    }
}

fn inapplicable() -> NonPublicIndex {
    Fixture::index(SchemaState::WRITE_REORGANIZATION, BackfillState::INAPPLICABLE)
}

fn running() -> NonPublicIndex {
    Fixture::index(SchemaState::WRITE_REORGANIZATION, BackfillState::RUNNING)
}

fn merging() -> NonPublicIndex {
    Fixture::index(SchemaState::WRITE_REORGANIZATION, BackfillState::MERGING)
}

fn delete_only() -> NonPublicIndex {
    Fixture::index(SchemaState::DELETE_ONLY, BackfillState::RUNNING)
}

fn put(handle: i64, key_version: u8) -> TempIndexValueElem {
    TempIndexValueElem {
        value: tidb_tablecodec::encode_handle_in_unique_index_value(&tidb_kv::IntHandle::new(handle).into(), false),
        handle: None,
        key_version,
        delete: false,
        distinct: true,
        global: false,
    }
}

fn tombstone(handle: i64, key_version: u8) -> TempIndexValueElem {
    TempIndexValueElem {
        value: Vec::new(),
        handle: Some(tidb_kv::IntHandle::new(handle).into()),
        delete: true,
        ..put(handle, key_version)
    }
}

fn history(elements: &[TempIndexValueElem]) -> Vec<u8> {
    elements.iter().fold(Vec::new(), |raw, element| encode_temp_value(&raw, element).unwrap())
}

/// Go `TestUniqueIndexMergeDeleteMarkerSameHandle`.
#[test]
fn test_unique_index_merge_delete_marker_same_handle() {
    // Merging delete followed by inapplicable reinsert.
    let t = Fixture::new();
    assert_eq!(t.create(&inapplicable(), VALUE, 1), None);
    t.delete(&merging(), VALUE, 1);
    assert_eq!(t.create(&inapplicable(), VALUE, 1), None);
    assert_eq!(t.create(&merging(), VALUE, 2), Some(1));

    // Running update leaves a stale normal key.
    let t = Fixture::new();
    assert_eq!(t.create(&inapplicable(), VALUE, 1), None);
    t.delete(&running(), VALUE, 1);
    assert_eq!(t.create(&running(), OTHER_VALUE, 1), None);
    assert_eq!(t.create(&running(), VALUE, 2), None);

    // Moved owner with another handle deleted: its row still exists after
    // moving to another indexed value.
    for (create, delete) in [(running(), running()), (running(), merging()), (merging(), merging())] {
        let t = Fixture::new();
        assert_eq!(t.create(&inapplicable(), VALUE, 1), None);
        t.add_row(1);
        t.delete(&running(), VALUE, 1);
        assert_eq!(t.create(&running(), OTHER_VALUE, 1), None);
        assert_eq!(t.create(&create, VALUE, 2), None);
        t.delete(&delete, VALUE, 2);
        let (owner, raw) = t.owner(M);
        assert_eq!(owner, None);
        let elements = tidb_tablecodec::decode_temp_index_value(&raw).unwrap();
        assert_eq!(elements.len(), 3);
        assert!(elements[0].delete);
        assert_eq!(elements[0].handle.as_ref().map(int_handle), Some(1));
    }

    // The latest delete is another handle's; the owner's own history decides.
    for (name, owner_element, reader, duplicated) in [
        ("latest owner insert supersedes old delete", Some(put(1, B)), M, Some(1)),
        ("owner pre-reorg delete is covered by backfill", Some(tombstone(1, D)), M, Some(1)),
        ("owner merging delete precedes normal reinsert", Some(tombstone(1, M)), M, Some(1)),
        ("owner rollback delete hides running normal key", Some(tombstone(1, D)), B, None),
        ("live normal owner has no temporary history", None, M, Some(1)),
    ] {
        let t = Fixture::new();
        assert_eq!(t.create(&inapplicable(), VALUE, 1), None);
        t.add_row(1);
        let mut elements: Vec<_> = owner_element.into_iter().flat_map(|latest| [tombstone(1, B), latest]).collect();
        elements.push(tombstone(2, M));
        let raw = history(&elements);
        t.set(t.temp_key(VALUE), raw.clone());
        assert_eq!(t.owner(reader), (duplicated, raw), "{name}");
    }

    // A rollback writer writes only a temporary delete marker for the old
    // value, so the normal key can still point to the updated row.
    let t = Fixture::new();
    assert_eq!(t.create(&inapplicable(), VALUE, 1), None);
    t.delete(&delete_only(), VALUE, 1);
    assert_eq!(t.create(&running(), VALUE, 2), None);

    // Pre-reorg delete and reinsert before merge: a delete-only reinsert
    // leaves the marker intact, and backfill indexes the row.
    let t = Fixture::new();
    t.delete(&delete_only(), VALUE, 1);
    assert_eq!(t.create(&inapplicable(), VALUE, 1), None);
    let ready = Fixture::index(SchemaState::WRITE_REORGANIZATION, BackfillState::READY_TO_MERGE);
    assert_eq!(t.create(&ready, VALUE, 2), Some(1));

    // Merging delete leaves a stale normal key for another handle: neither
    // row exists, so it must not reject the value's reuse.
    let t = Fixture::new();
    assert_eq!(t.create(&inapplicable(), VALUE, 2), None);
    t.delete(&running(), VALUE, 2);
    assert_eq!(t.create(&running(), VALUE, 1), None);
    t.delete(&merging(), VALUE, 1);
    let origin = t.table.get_key_in_txn(&t.store, &t.normal_key(VALUE)).unwrap().expect("the stale normal key");
    assert_eq!(decode_handle_in_index_value(&origin).unwrap().as_ref().map(int_handle), Some(2));
    assert_eq!(t.create(&merging(), VALUE, 1), None);

    // Delete-only marker followed by inapplicable reinsert: pre-reorg deletes
    // write only the temp key, and merge skips this marker.
    let t = Fixture::new();
    t.delete(&delete_only(), VALUE, 1);
    assert_eq!(t.create(&inapplicable(), VALUE, 1), None);
    assert_eq!(t.owner(D).0, None);
    assert_eq!(t.owner(M).0, Some(1));
    assert_eq!(t.create(&merging(), VALUE, 2), Some(1));

    // Delete-only update frees the old value: backfill sees the updated one,
    // so there is no stale normal key.
    let t = Fixture::new();
    t.delete(&delete_only(), VALUE, 1);
    assert_eq!(t.create(&inapplicable(), OTHER_VALUE, 1), None);
    assert_eq!(t.create(&merging(), VALUE, 2), None);

    for (name, writer, reader, origin, duplicated) in [
        ("pre-reorg insert before backfill", D, D, None, Some(1)),
        ("pre-reorg insert during backfill", D, B, None, Some(1)),
        ("running insert before merge", B, M, None, Some(1)),
        ("pre-reorg insert after normal deletion", D, M, None, None),
        ("pre-reorg insert after owner change", D, M, Some(2), Some(2)),
        ("merging insert after normal deletion", M, M, None, None),
        ("merging insert after owner change", M, M, Some(2), Some(2)),
    ] {
        let t = Fixture::new();
        let raw = history(&[put(1, writer)]);
        t.set(t.temp_key(VALUE), raw.clone());
        if let Some(origin) = origin {
            assert_eq!(t.create(&inapplicable(), VALUE, origin), None, "{name}");
        }
        assert_eq!(t.owner(reader), (duplicated, raw.clone()), "{name}");
        if duplicated.is_none() {
            // Reusing a freed key must retain the old history and append the
            // new owner.
            assert_eq!(t.create(&merging(), VALUE, 2), None, "{name}");
            let (owner, stored) = t.owner(reader);
            assert_eq!(owner, Some(2), "{name}");
            assert!(stored.starts_with(&raw), "{name}");
            let elements = tidb_tablecodec::decode_temp_index_value(&stored).unwrap();
            assert_eq!((elements.len(), elements[1].delete, elements[1].key_version), (2, false, M), "{name}");
        }
    }
}

/// Go `TestPrefetchUniqueIndicesWithRetainedTempPuts`: one batch read warms
/// each row's temporary key and the normal key its duplicate check may need.
#[test]
fn test_prefetch_unique_indices_with_retained_temp_puts() {
    let mut t = Fixture::new();
    let index = merging();
    t.table.add_nonpublic_index(index.index.clone(), index.state, index.backfill_state);
    let rows: Vec<[Datum; 2]> = (0..4).map(|i| [Datum::Int(100 + i), Datum::Int(i)]).collect();
    for i in 0..4 {
        assert_eq!(t.create(&index, i, i + 1), None);
    }
    let rows: Vec<&[Datum]> = rows.iter().map(|row| row.as_slice()).collect();
    let found = t.table.prefetch_unique_indices(&t.store, &rows, &tidb_exprctx::NoColumns).unwrap();
    assert_eq!(found.len(), 8);
    for i in 0..4 {
        assert!(found.contains_key(&Key::from_bytes(t.normal_key(i))));
        assert!(found.contains_key(&Key::from_bytes(t.temp_key(i))));
        let conflicts = t.table.insert_row_conflicts(&t.store, rows[i as usize], &tidb_exprctx::NoColumns).unwrap();
        assert_eq!(conflicts.iter().map(|conflict| conflict.handle.clone()).collect::<Vec<_>>(), [TableHandle::Int(i + 1)]);
    }

    // Changes of the same statement override what the prefetch read.
    t.store.delete(Key::from_bytes(t.normal_key(0))).unwrap();
    assert!(t.table.insert_row_conflicts(&t.store, rows[0], &tidb_exprctx::NoColumns).unwrap().is_empty());
    t.set(t.normal_key(1), put(100, M).value);
    let conflicts = t.table.insert_row_conflicts(&t.store, rows[1], &tidb_exprctx::NoColumns).unwrap();
    assert_eq!(conflicts[0].handle, TableHandle::Int(100));
}
