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

//! Go `pkg/executor/executor_pkg_test.go`'s
//! `TestPrefetchUniqueIndicesWithRetainedTempPuts` (accfa46567).

use tidb_datatype::{FieldType, FieldTypeCode};
use tidb_kv::storage::MemTableStorage;
use tidb_model::{BackfillState, ColumnInfo, GoShared, IndexColumn, IndexInfo, SchemaState};
use tidb_tablecodec::{TempIndexValueElem, TEMP_INDEX_KEY_TYPE_MERGE};

use super::*;
use crate::insert_common::prefetch_unique_indices;

/// `create table t (id int primary key, b int)`, whose `unique key idx(b)` a
/// DDL is merging.
fn merging_table() -> TableCommon {
    let columns = (1..=2)
        .map(|id| {
            tidb_table::column::Column::new(GoShared::new(ColumnInfo {
                id,
                field_type: FieldType::new(FieldTypeCode::LongLong),
                ..ColumnInfo::default()
            }))
        })
        .collect();
    let mut table = TableCommon::with_collation(1, columns, false);
    table.set_name("t");
    table.set_pk_handle_offset(0);
    table.add_nonpublic_index(Index::new(
        IndexInfo {
            id: 1,
            name: tidb_ast::CiString::new("idx"),
            unique: true,
            columns: vec![IndexColumn {
                offset: 1,
                length: tidb_datatype::UNSPECIFIED_LENGTH,
                ..IndexColumn::default()
            }]
            .into(),
            state: SchemaState::WRITE_REORGANIZATION,
            backfill_state: BackfillState::MERGING,
            ..IndexInfo::default()
        },
        vec![1],
    ));
    table
}

/// One batch read warms each row's temporary key and the normal key its
/// duplicate check may need.
#[test]
fn test_prefetch_unique_indices_with_retained_temp_puts() {
    let table = merging_table();
    let store = MemTableStorage::new();
    let rows: Vec<[Datum; 2]> = (0..4).map(|i| [Datum::Int(100 + i), Datum::Int(i)]).collect();
    let ctx = crate::StmtContext::default();
    let checked = get_keys_need_check(&ctx, &table, None, false, rows.iter().map(|row| row.as_slice())).unwrap();
    let mut keys = Vec::new();
    for (i, r) in checked.iter().enumerate() {
        let [uk] = r.unique_keys.as_slice() else { panic!("one unique key") };
        assert!(uk.is_temp_index_key());
        let value = tidb_tablecodec::encode_handle_in_unique_index_value(
            &tidb_kv::IntHandle::new(i as i64 + 1).into(),
            false,
        );
        let mut temp_value = Vec::new();
        TempIndexValueElem {
            value: value.clone(),
            key_version: TEMP_INDEX_KEY_TYPE_MERGE,
            distinct: true,
            handle: None,
            delete: false,
            global: false,
        }
        .encode(&mut temp_value)
        .unwrap();
        let origin = uk.origin_key().unwrap();
        store.set(origin.clone(), value).unwrap();
        store.set(uk.new_key.clone(), temp_value).unwrap();
        keys.push((uk.new_key.clone(), origin));
    }
    let found = prefetch_unique_indices(&store, &checked).unwrap();
    assert_eq!(found.len(), 8);
    let owner = |i: usize| {
        checked[i].unique_keys[0].fetch_duplicated_handle(&table, &store, checked[i].physical_id).unwrap()
    };
    for (i, (temp, origin)) in keys.iter().enumerate() {
        assert!(found.contains_key(temp) && found.contains_key(origin));
        assert_eq!(owner(i), Some((1, TableHandle::Int(i as i64 + 1))));
        assert_eq!(
            checked[i].unique_keys[0].dup_err(&table, checked[i].row).message,
            format!("Duplicate entry '{i}' for key 't.idx'")
        );
    }

    // Changes of the same statement override what the prefetch read.
    store.delete(keys[0].1.clone()).unwrap();
    assert_eq!(owner(0), None);
    let changed = tidb_tablecodec::encode_handle_in_unique_index_value(&tidb_kv::IntHandle::new(100).into(), false);
    store.set(keys[1].1.clone(), changed).unwrap();
    assert_eq!(owner(1), Some((1, TableHandle::Int(100))));
}
