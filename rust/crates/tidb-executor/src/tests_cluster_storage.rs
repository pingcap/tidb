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

//! The cluster storage seam (`tidb_store_driver_txn::cluster_storage`) under the tables
//! the executor builds over it.

use tidb_kv::cluster_storage::*;
use tidb_store_driver_txn::cluster_storage::*;
use tidb_store_driver_txn::cluster_storage_test_util::*;
use tidb_kv::storage::StorageError;
use std::sync::Arc;
use crate::driver::update_record::update_record_opt;
use tidb_table::tables::{AddRecordOpt, DupKeyCheckMode};
use tidb_kv::Key;
    fn mutation_batch_table() -> tidb_table::tables::TableCommon {
        use tidb_table::tables::TableCommon;
        use tidb_table::tables::Index;
        use tidb_datatype::{FieldType, FieldTypeCode};
        let mut table = TableCommon::new(
            42,
            ["id", "v"]
                .iter()
                .enumerate()
                .map(|(i, name)| tidb_table::column::Column::new(tidb_model::GoShared::new(tidb_model::ColumnInfo {
                    id: i as i64 + 1,
                    name: tidb_ast::CiString::new(name.to_string()),
                    field_type: FieldType::new(FieldTypeCode::LongLong),
                    version: tidb_model::column::CURR_LATEST_COLUMN_INFO_VERSION,
                    state: tidb_model::SchemaState::PUBLIC,
                    ..tidb_model::ColumnInfo::default()
                })))
                .collect(),
        );
        table.set_pk_handle_offset(0);
        table.add_index(
            Index {
                info: tidb_model::GoShared::new(tidb_model::IndexInfo {
                    id: 1,
                    name: tidb_ast::CiString::new("u"),
                    unique: true,
                    columns: (vec![1])
                        .iter()
                        .enumerate()
                        .map(|(position, _)| tidb_model::IndexColumn {
                            length: (vec![-1]).get(position).copied().unwrap_or(tidb_datatype::UNSPECIFIED_LENGTH),
                            ..tidb_model::IndexColumn::default()
                        })
                        .collect::<Vec<_>>()
                        .into(),
                    state: tidb_model::SchemaState::PUBLIC,
                    ..tidb_model::IndexInfo::default()
                }),
                column_offsets: vec![1],
                clustered_primary: false,
            },
            false,
        );
        table
    }

    /// Go `executorBuilder.getSnapshot`: a reader outside a locking subtree
    /// reads at the statement's read timestamp, one inside it at the
    /// for-update timestamp. Both are contexts over the statement's own data,
    /// not copies of it.
    #[test]
    fn a_read_view_changes_the_store_and_shares_the_statement() {
        let slot = Arc::new(SwappableSnapshot::new());
        let ctx = crate::StmtContext::default()
            .with_txn_store(Box::new(storage(&[(b"k", b"for update")]).0.with_read_view_slot(Arc::clone(&slot))));
        assert!(ctx.statement_read_view().is_none() && ctx.for_update_view().is_none());
        assert!(slot.bind(Arc::new(SharedMockSnapshot::default())).is_none());
        let views = [ctx.statement_read_view(), ctx.statement_read_view()].map(Option::unwrap);
        drop(slot.unbind());
        assert!(ctx.statement_read_view().is_none());
        // The next statement's snapshot is read through the same view.
        let next = Arc::new(SharedMockSnapshot::new(MockSnapshot {
            data: [(b"k".to_vec(), b"read".to_vec())].into(),
            ..MockSnapshot::default()
        }));
        assert!(slot.bind(Arc::clone(&next) as _).is_none());

        let value = |ctx: &crate::StmtContext| ctx.txn_store_ref().unwrap().get(&key(b"k")).unwrap();
        let reader = ctx.statement_read_view().unwrap();
        let locker = reader.clone().for_update_view().unwrap();
        assert_eq!((value(&ctx), value(&reader), value(&locker)), (b"for update".to_vec(), b"read".to_vec(), b"for update".to_vec()));
        assert!(locker.for_update_view().is_none());
        assert_eq!((value(&views[0]), value(&views[1]), next.lock().unwrap().gets.len()), (b"read".to_vec(), b"read".to_vec(), 3));
        for view in [&reader, &locker] {
            assert!(std::ptr::eq(&raw const **view, &raw const *ctx));
        }
    }

    #[test]
    fn table_mutation_batch_pessimistic_update_defers_destination_check() {
        use tidb_table::tables::TableHandle;
        use tidb_datatype::Datum;
        for (pessimistic, ignore, expected_reads) in
            [(true, false, 0), (false, false, 1), (true, true, 1)]
        {
            let (store, snapshot, buffer) = storage(&[]);
            let table = mutation_batch_table();
            let old = [Datum::Int(1), Datum::Int(10)];
            let new = [Datum::Int(1), Datum::Int(20)];
            let ctx = crate::StmtContext::for_dml(false, true, ignore).with_txn_store(Box::new(store.clone()))
                .with_pessimistic_transaction(pessimistic);
            table
                .add_record(&store, &old, None, AddRecordOpt::new(), &ctx)
                .unwrap();
            for key in buffer.staged_keys() {
                snapshot
                    .lock()
                    .unwrap()
                    .data
                    .insert(key.clone().into_bytes(), buffer.get(&key).unwrap().unwrap());
            }
            buffer.reset();
            snapshot.lock().unwrap().gets.clear();
            table
                .update_row(&store, &TableHandle::Int(1), &old, &new, update_record_opt(false, ctx.ignore_err(), &ctx), &ctx)
                .unwrap();
            assert_eq!(
                snapshot.lock().unwrap().gets.len(),
                expected_reads,
                "pessimistic={pessimistic}, ignore={ignore}"
            );
            let new_index = buffer
                .staged_keys()
                .into_iter()
                .find(|key| key.as_bytes()[10] == b'i' && buffer.get(key).unwrap().is_some())
                .unwrap();
            let flags = buffer.get_flags(new_index.as_bytes()).unwrap();
            assert_eq!(flags.has_presume_key_not_exists(), pessimistic && !ignore);
            assert!(flags.has_assert_not_exist());
        }
    }

    #[test]
    fn table_mutation_batch_moved_primary_defers_check_with_duplicate_hint() {
        use tidb_table::tables::TableHandle;
        use tidb_datatype::Datum;
        let (store, snapshot, buffer) = storage(&[]);
        let table = mutation_batch_table();
        let old = [Datum::Int(1), Datum::Null];
        let new = [Datum::Int(2), Datum::Null];
        let ctx = crate::StmtContext::default().with_txn_store(Box::new(store.clone())).with_pessimistic_transaction(true);
        table
            .add_record(&store, &old, None, AddRecordOpt::new(), &ctx)
            .unwrap();
        for key in buffer.staged_keys() {
            snapshot
                .lock()
                .unwrap()
                .data
                .insert(key.clone().into_bytes(), buffer.get(&key).unwrap().unwrap());
        }
        buffer.reset();
        snapshot.lock().unwrap().gets.clear();
        table
            .update_row(&store, &TableHandle::Int(1), &old, &new, update_record_opt(false, ctx.ignore_err(), &ctx), &ctx)
            .unwrap();
        assert!(snapshot.lock().unwrap().gets.is_empty());
        let key = Key::from_bytes(tidb_tablecodec::table_key::encode_row_key_with_handle(
            42,
            &tidb_tablecodec::table_key::TableHandle::Int(2),
        ));
        assert!(buffer.get_flags(key.as_bytes()).unwrap().has_presume_key_not_exists());
        assert_eq!(
            buffer.duplicate_key_hint_for(key.as_bytes()).value,
            "2"
        );
    }

    /// A heap table hashed by `v` into the partitions 43 and 44.
    fn hash_partitioned_table() -> (tidb_table::tables::TableCommon, tidb_table::partition_routing::PartitionExpr) {
        use tidb_table::tables::TableCommon;
        use tidb_table::partition_routing::{PartitionKind, PartitionExpr};
        use tidb_datatype::{FieldType, FieldTypeCode};
        use tidb_expr::expression::{Column, Expression};
        let mut table = TableCommon::new(
            42,
            ["v", "payload"]
                .iter()
                .enumerate()
                .map(|(i, name)| tidb_table::column::Column::new(tidb_model::GoShared::new(tidb_model::ColumnInfo {
                    id: i as i64 + 1,
                    name: tidb_ast::CiString::new(name.to_string()),
                    field_type: FieldType::new(FieldTypeCode::LongLong),
                    version: tidb_model::column::CURR_LATEST_COLUMN_INFO_VERSION,
                    state: tidb_model::SchemaState::PUBLIC,
                    ..tidb_model::ColumnInfo::default()
                })))
                .collect(),
        );
        let mut column = Column::new(1, FieldType::new(FieldTypeCode::LongLong));
        column.index = 0;
        let partition = PartitionExpr {
            kind: PartitionKind::Hash,
            expr: Expression::Column(column),
            dependencies: vec!["v".into()],
        };
        table.set_partition(partition.clone());
        table.meta().write().partition = Some(tidb_model::GoShared::new(
            tidb_model::partition::PartitionInfo {
                enable: true,
                definitions: [43, 44]
                .into_iter()
                .map(|id| tidb_model::partition::PartitionDefinition {
                    id,
                    name: tidb_ast::CiString::new(id.to_string()),
                    ..Default::default()
                })
                .collect::<Vec<_>>()
                    .into(),
                ..Default::default()
            },
        ));
        (table, partition)
    }

    /// The record key of `handle` in the partition `id`.
    fn partition_record_key(id: i64, handle: i64) -> Key {
        Key::from_bytes(tidb_tablecodec::table_key::encode_row_key_with_handle(
            id,
            &tidb_tablecodec::table_key::TableHandle::Int(handle),
        ))
    }

    /// Go writes a row of a partition being reorganized through
    /// `TableCommon.addRecord`/`removeRecord`/`updateRecord` in both
    /// partitions: each counts in its own partition's statistics delta.
    #[test]
    fn a_partition_reorganization_counts_its_double_writes() {
        use tidb_datatype::Datum;
        use tidb_table::tables::{PartitionDoubleWrite, TableHandle};
        let (store, _, buffer) = storage(&[]);
        let (mut table, partition) = hash_partitioned_table();
        // Both definition sets are the same scheme here, so what the row's own
        // partition is, its copy's is too: only 43 is being reorganized.
        table.set_partition_reorg(Some(PartitionDoubleWrite {
            spec: partition,
            reorganize: [43].into(),
            double_write: [45, 46].into(),
            delete_only: false,
            index_modes: std::collections::BTreeMap::new(),
        }));
        {
            let partition = table.meta().read().partition.clone().unwrap();
            let mut partition = partition.write();
            partition.adding_definitions = [45, 46]
                .into_iter()
                .map(|id| tidb_model::partition::PartitionDefinition { id, ..Default::default() })
                .collect::<Vec<_>>()
                .into();
        }
        let writes = Arc::new(tidb_variable::table_delta::TxnWrites::default());
        let ctx = crate::StmtContext::default()
            .with_txn_store(Box::new(store.clone()))
            .with_txn_writes(Arc::clone(&writes));
        let deltas = || {
            [43, 44, 45, 46].map(|id| {
                writes.table_delta_map.snapshot().get(&id).map_or((0, 0), |delta| (delta.delta, delta.count))
            })
        };
        let stored = |id| buffer.get(&partition_record_key(id, 1)).flatten().is_some();

        let row = [Datum::Int(0), Datum::Int(10)];
        table.add_record(&store, &row, Some(1), AddRecordOpt::new(), &ctx).unwrap();
        assert_eq!((stored(43), stored(45)), (true, true));
        assert_eq!(deltas(), [(1, 1), (0, 0), (1, 1), (0, 0)]);

        let new = [Datum::Int(0), Datum::Int(20)];
        let opt = update_record_opt(false, false, &ctx);
        table.update_row(&store, &TableHandle::Int(1), &row, &new, opt, &ctx).unwrap();
        // The copy is removed and added again.
        assert_eq!((stored(43), stored(45)), (true, true));
        assert_eq!(deltas(), [(1, 2), (0, 0), (1, 3), (0, 0)]);

        table.remove_record(&store, &TableHandle::Int(1), &new, &ctx).unwrap();
        assert_eq!((stored(43), stored(45)), (false, false));
        assert_eq!(deltas(), [(0, 3), (0, 0), (0, 4), (0, 0)]);
    }

    #[test]
    fn table_mutation_batch_partition_move_preserves_repeated_hidden_handle() {
        use tidb_table::tables::TableHandle;
        use tidb_datatype::Datum;
        let (store, _, buffer) = storage(&[]);
        let (table, _) = hash_partitioned_table();
        let ctx = crate::StmtContext::default().with_txn_store(Box::new(store.clone()));
        let first = [Datum::Int(0), Datum::Int(10)];
        let second = [Datum::Int(1), Datum::Int(20)];
        // Go `adjustImplicitRowID`: a written row id moves the counter past it.
        table.rebase_implicit_row_id(1, Some(&ctx)).unwrap();
        for row in [&first, &second] {
            table
                .add_record(&store, row, Some(1), AddRecordOpt::new(), &ctx)
                .unwrap();
        }
        let key = partition_record_key;
        let original_first = buffer.get(&key(43, 1));
        let new = [Datum::Int(0), Datum::Int(20)];
        table
            .update_row(&store, &TableHandle::Int(1), &second, &new, update_record_opt(false, ctx.ignore_err(), &ctx), &ctx)
            .unwrap();
        assert_eq!(buffer.get(&key(43, 1)), original_first);
        assert_eq!(buffer.get(&key(44, 1)), Some(None));
        assert!(buffer
            .staged_keys()
            .iter()
            .any(|k| tidb_tablecodec::table_key::decode_table_id(k.as_bytes()) == 43
                && *k != key(43, 1)
                && buffer.get(k).unwrap().is_some()));
    }

    #[test]
    fn table_writes_preserve_go_assertions_through_the_native_buffer() {
        use tidb_table::tables::TableHandle;
        use tidb_table::tables::TableCommon;
        use tidb_table::tables::Index;
        use tidb_datatype::{Datum, FieldType, FieldTypeCode};

        fn flags(buffer: &MutationBuffer, key: &Key) -> tikv_client::kv::KeyFlags {
            buffer.get_flags(key.as_bytes()).unwrap()
        }
        fn publish(buffer: &MutationBuffer, snapshot: &SharedMockSnapshot) {
            let mut snapshot = snapshot.lock().unwrap();
            for key in buffer.staged_keys() {
                match buffer.get(&key).unwrap() {
                    Some(value) => {
                        snapshot.data.insert(key.into_bytes(), value);
                    }
                    None => {
                        snapshot.data.remove(key.as_bytes());
                    }
                }
            }
            buffer.reset();
        }

        for (lazy, pessimistic) in [(false, false), (false, true), (true, false), (true, true)] {
            let (mut store, snapshot, buffer) = storage(&[]);
            let mut table = TableCommon::new(
                42,
                vec![tidb_table::column::Column::new(tidb_model::GoShared::new(tidb_model::ColumnInfo {
                    id: 1,
                    name: tidb_ast::CiString::new("a"),
                    field_type: FieldType::new(FieldTypeCode::LongLong),
                    version: tidb_model::column::CURR_LATEST_COLUMN_INFO_VERSION,
                    state: tidb_model::SchemaState::PUBLIC,
                    ..tidb_model::ColumnInfo::default()
                }))],
            );
            for (id, unique) in [(1, true), (2, false)] {
                table.add_index(
                    Index {
                        info: tidb_model::GoShared::new(tidb_model::IndexInfo {
                            id: id,
                            name: tidb_ast::CiString::new(format!("idx{id}")),
                            unique: unique,
                            columns: (vec![0])
                                .iter()
                                .enumerate()
                                .map(|(position, _)| tidb_model::IndexColumn {
                                    length: (vec![-1]).get(position).copied().unwrap_or(tidb_datatype::UNSPECIFIED_LENGTH),
                                    ..tidb_model::IndexColumn::default()
                                })
                                .collect::<Vec<_>>()
                                .into(),
                            state: tidb_model::SchemaState::PUBLIC,
                            ..tidb_model::IndexInfo::default()
                        }),
                        column_offsets: vec![0],
                        clustered_primary: false,
                    },
                    false,
                );
            }
            let ctx = crate::StmtContext::default().with_txn_store(Box::new(store.clone())).with_pessimistic_transaction(pessimistic);
            let row = [Datum::Int(7)];
            let handle = TableHandle::Int(1);
            table
                .add_record(&store, &row, Some(1), AddRecordOpt::new().with_dup_key_check(if lazy { DupKeyCheckMode::Lazy } else { DupKeyCheckMode::InPlace }), &ctx)
                .unwrap();
            let keys = buffer.staged_keys();
            assert_eq!(keys.len(), 3);
            for key in &keys {
                let flag = flags(&buffer, key);
                if lazy && !pessimistic {
                    assert!(
                        flag.has_assert_unknown(),
                        "lazy optimistic key {key:?}: {flag:?}"
                    );
                } else {
                    assert!(
                        flag.has_assert_not_exist(),
                        "eager/pessimistic key {key:?}: {flag:?}"
                    );
                }
            }

            let checkpoint = buffer.checkpoint();
            table
                .remove_record(&store, &handle, &row, &ctx)
                .unwrap();
            for key in &keys {
                let flag = flags(&buffer, key);
                assert_eq!(buffer.get(key), Some(None));
                assert_eq!(flag.has_assert_unknown(), lazy && !pessimistic);
                assert_eq!(flag.has_assert_not_exist(), !(lazy && !pessimistic));
            }
            buffer.restore(checkpoint);
            buffer.release(checkpoint);
            for key in &keys {
                assert!(buffer.get(key).unwrap().is_some());
            }
            publish(&buffer, &snapshot);

            let updated = [Datum::Int(8)];
            table
                .update_row(&store, &handle, &row, &updated, update_record_opt(false, ctx.ignore_err(), &ctx), &ctx)
                .unwrap();
            assert_eq!(buffer.staged_keys().len(), 5);
            for key in buffer.staged_keys() {
                let flag = flags(&buffer, &key);
                if keys.contains(&key) {
                    assert!(
                        flag.has_assert_exist(),
                        "updated/deleted key {key:?}: {flag:?}"
                    );
                } else {
                    assert!(
                        flag.has_assert_not_exist(),
                        "new index key {key:?}: {flag:?}"
                    );
                }
            }
            publish(&buffer, &snapshot);
            table
                .delete_row_with_context(&mut store, &handle, &ctx)
                .unwrap();
            assert_eq!(buffer.staged_keys().len(), 3);
            for key in buffer.staged_keys() {
                assert!(flags(&buffer, &key).has_assert_exist());
                assert_eq!(buffer.get(&key), Some(None));
            }
            // A reinsert over a local deletion retains the first assertion.
            table
                .add_record(&store, &updated, Some(1), AddRecordOpt::new().with_dup_key_check(DupKeyCheckMode::Lazy), &ctx)
                .unwrap();
            for key in buffer.staged_keys() {
                assert!(flags(&buffer, &key).has_assert_exist());
                assert!(!flags(&buffer, &key).has_presume_key_not_exists());
            }

            // A local tombstone with no prior assertion is different from a
            // local miss. Unique keys use NotExist even for a lazy insert.
            let non_unique = table.index_list_for_check().remove(1);
            let non_unique_key = Key::from_bytes(
                table
                    .index_keys_for_check(
                        &non_unique,
                        &updated,
                        &handle,
                        table.table_id(),
                        &ctx.session_zone(),
                    )
                    .unwrap()
                    .remove(0)
                    .0,
            );
            let keys = buffer.staged_keys();
            buffer.reset();
            for key in keys {
                buffer.delete(key).unwrap();
            }
            table
                .add_record(&store, &updated, Some(1), AddRecordOpt::new().with_dup_key_check(DupKeyCheckMode::Lazy), &ctx)
                .unwrap();
            for key in buffer.staged_keys() {
                let flag = flags(&buffer, &key);
                if key == non_unique_key && !pessimistic {
                    assert!(flag.has_assert_unknown());
                } else {
                    assert!(flag.has_assert_not_exist());
                }
                assert!(!flag.has_presume_key_not_exists());
            }

            // Moving a clustered handle deletes existing keys and inserts
            // new keys; it cannot assert existence for the new record key.
            buffer.reset();
            snapshot.lock().unwrap().data.clear();
            table.set_pk_handle_offset(0);
            table
                .add_record(&store, &row, None, AddRecordOpt::new(), &ctx)
                .unwrap();
            publish(&buffer, &snapshot);
            table
                .update_row(&store, &TableHandle::Int(7), &row, &updated, update_record_opt(false, ctx.ignore_err(), &ctx), &ctx)
                .unwrap();
            assert_eq!(buffer.staged_keys().len(), 6);
            for key in buffer.staged_keys() {
                if buffer.get(&key).unwrap().is_none() {
                    assert!(flags(&buffer, &key).has_assert_exist());
                } else {
                    assert!(flags(&buffer, &key).has_assert_not_exist());
                }
            }
        }
    }

    #[test]
    fn insert_dup_check_is_in_place_eagerly_and_local_only_lazily() {
        use tidb_table::tables::TableCommon;
        use tidb_table::tables::Index;
        use tidb_tablecodec::table_key::{encode_row_key_with_handle, TableHandle};
        use tidb_datatype::{Datum, FieldType, FieldTypeCode};

        let record_key = Key::from_bytes(encode_row_key_with_handle(42, &TableHandle::Int(1)));
        let mut snapshot = MockSnapshot {
            ..MockSnapshot::default()
        };
        snapshot
            .data
            .insert(record_key.as_bytes().to_vec(), b"committed row".to_vec());
        let snapshot = std::sync::Arc::new(SharedMockSnapshot::new(snapshot));
        let buffer = MutationBuffer::new();
        let handle: Arc<dyn ClusterSnapshot> = Arc::clone(&snapshot) as _;
        let store = ClusterTableStorage::new(buffer.clone(), handle);
        let mut table = TableCommon::new(
            42,
            vec![tidb_table::column::Column::new(tidb_model::GoShared::new(tidb_model::ColumnInfo {
                id: 1,
                name: tidb_ast::CiString::new("a"),
                field_type: FieldType::new(FieldTypeCode::LongLong),
                version: tidb_model::column::CURR_LATEST_COLUMN_INFO_VERSION,
                state: tidb_model::SchemaState::PUBLIC,
                ..tidb_model::ColumnInfo::default()
            }))],
        );
        let ctx = crate::StmtContext::default().with_txn_store(Box::new(store.clone()));
        let row = [Datum::Int(7)];
        table.add_index(
            Index {
                info: tidb_model::GoShared::new(tidb_model::IndexInfo {
                    id: 1,
                    name: tidb_ast::CiString::new("unique_a"),
                    unique: true,
                    columns: (vec![0])
                        .iter()
                        .enumerate()
                        .map(|(position, _)| tidb_model::IndexColumn {
                            length: (vec![-1]).get(position).copied().unwrap_or(tidb_datatype::UNSPECIFIED_LENGTH),
                            ..tidb_model::IndexColumn::default()
                        })
                        .collect::<Vec<_>>()
                        .into(),
                    state: tidb_model::SchemaState::PUBLIC,
                    ..tidb_model::IndexInfo::default()
                }),
                column_offsets: vec![0],
                clustered_primary: false,
            },
            false,
        );

        // In place: the committed duplicate is reported at statement time,
        // exactly Go's eager `txn.Get` arm finding the key.
        let error = table
            .add_record(&store, &row, Some(1), AddRecordOpt::new(), &ctx)
            .unwrap_err();
        assert!(matches!(
            error,
            tidb_table::tables::KvTableError::Mysql(ref error)
                if error.equal(&tidb_kv::kv_errors::ERR_KEY_EXISTS)
        ));
        assert!(buffer.take_presume_not_exists().is_empty());

        // Lazy: the same statement reads nothing from the cluster, succeeds,
        // and stages the row presumed absent for the commit to verify.
        let error_count = snapshot.lock().unwrap().gets.len();
        table
            .add_record(&store, &row, Some(1), AddRecordOpt::new().with_dup_key_check(DupKeyCheckMode::Lazy), &ctx)
            .unwrap();
        assert_eq!(snapshot.lock().unwrap().gets.len(), error_count);
        let marks = buffer.take_presume_not_exists();
        assert!(marks.contains(&record_key));
        assert_eq!(
            marks.len(),
            2,
            "record and unique index share the lazy policy"
        );
        let index_key = marks
            .iter()
            .find(|key| tidb_tablecodec::table_key::is_index_key(key.as_bytes()))
            .unwrap()
            .clone();

        let checkpoint = buffer.checkpoint();
        assert!(
            matches!(
                table.add_record(&store, &row, Some(2), AddRecordOpt::new().with_dup_key_check(DupKeyCheckMode::Lazy), &ctx),
                Err(tidb_table::tables::KvTableError::Mysql(error))
                    if error.equal(&tidb_kv::kv_errors::ERR_KEY_EXISTS)
                        && error.message.starts_with("Duplicate entry '7' for key")
            ),
            "a duplicate staged by this transaction is checked locally"
        );
        buffer.restore(checkpoint);
        buffer.delete(index_key.clone()).unwrap();
        table
            .add_record(&store, &row, Some(2), AddRecordOpt::new().with_dup_key_check(DupKeyCheckMode::Lazy), &ctx)
            .unwrap();
        assert!(
            !buffer.take_presume_not_exists().contains(&index_key),
            "replacing a local tombstone does not add an absence assertion"
        );
        assert_eq!(snapshot.lock().unwrap().gets.len(), error_count);

        buffer.reset();
        snapshot.lock().unwrap().fail_with =
            Some(StorageError::Backend("index read failed".to_owned()));
        let error = table
            .add_record(
                &store,
                &[Datum::Int(8)],
                Some(3),
                AddRecordOpt::new(),
                &ctx,
            )
            .expect_err("a failed eager read is not an absent key");
        assert!(
            matches!(error, tidb_table::tables::KvTableError::Storage(StorageError::Backend(detail)) if detail.contains("index read failed"))
        );
        assert!(
            buffer.is_empty(),
            "read failure must not stage the index or record"
        );
    }

    #[test]
    fn unique_index_read_failures_are_not_absence() {
        use tidb_table::tables::TableHandle;
        use tidb_table::tables::TableCommon;
        use tidb_table::tables::Index;
        use tidb_datatype::{Datum, FieldType, FieldTypeCode};

        let mut failures = Vec::new();
        for operation in [
            "insert",
            "update",
            "partial_update",
            "conflicts",
        ] {
            for error in [
                StorageError::Backend("index unavailable".to_owned()),
                StorageError::Sql(crate::MysqlError::from_terror(&tidb_kv::kv_errors::ERR_WRITE_CONFLICT.gen_with_stack("write conflict"))),
            ] {
                let (mut store, snapshot, buffer) = storage(&[]);
                let mut table = TableCommon::new(
                    42,
                    ["id", "v"]
                        .into_iter()
                        .enumerate()
                        .map(|(i, name)| tidb_table::column::Column::new(tidb_model::GoShared::new(tidb_model::ColumnInfo {
                            id: i as i64 + 1,
                            name: tidb_ast::CiString::new(name.to_owned()),
                            field_type: FieldType::new(FieldTypeCode::LongLong),
                            version: tidb_model::column::CURR_LATEST_COLUMN_INFO_VERSION,
                            state: tidb_model::SchemaState::PUBLIC,
                            ..tidb_model::ColumnInfo::default()
                        })))
                        .collect(),
                );
                table.set_name("index_errors");
                table.set_pk_handle_offset(0);
                let index = Index {
                    info: tidb_model::GoShared::new(tidb_model::IndexInfo {
                        id: 1,
                        name: tidb_ast::CiString::new("unique_v"),
                        unique: true,
                        columns: (vec![1])
                            .iter()
                            .enumerate()
                            .map(|(position, _)| tidb_model::IndexColumn {
                                length: (vec![-1]).get(position).copied().unwrap_or(tidb_datatype::UNSPECIFIED_LENGTH),
                                ..tidb_model::IndexColumn::default()
                            })
                            .collect::<Vec<_>>()
                            .into(),
                        state: tidb_model::SchemaState::PUBLIC,
                        ..tidb_model::IndexInfo::default()
                    }),
                    column_offsets: vec![1],
                    clustered_primary: false,
                };
                let ctx = crate::StmtContext::default().with_txn_store(Box::new(store.clone()));
                table.add_index(index.clone(), false);
                if operation == "partial_update" {
                    let condition = tidb_model::generated_expr::parse_expression("v > 0").unwrap();
                    table
                        .add_partial_index_condition(
                            1,
                            "unique_v",
                            &condition,
                            &ctx.session_zone(),
                            b'\\',
                        )
                        .unwrap();
                }
                let old = [Datum::Int(1), Datum::Int(-1)];
                table.insert_row(&mut store, &old, &ctx).unwrap();
                table
                    .insert_row(&mut store, &[Datum::Int(2), Datum::Int(2)], &ctx)
                    .unwrap();
                for (key, value) in buffer.snapshot() {
                    snapshot
                        .lock()
                        .unwrap()
                        .data
                        .insert(key.into_bytes(), value.unwrap());
                }
                buffer.reset();
                let before = table.indexes().len();
                // Keep an earlier statement's write outside this checkpoint.
                buffer.set(key(b"earlier"), b"keep".to_vec()).unwrap();
                let checkpoint = buffer.checkpoint();
                snapshot.lock().unwrap().index_gets = 0;
                snapshot.lock().unwrap().fail_index_get =
                    Some((1, error.clone()));
                let candidate = [Datum::Int(3), Datum::Int(3)];
                let result = match operation {
                    "insert" => table.insert_row(&mut store, &candidate, &ctx).map(|_| ()),
                    "update" | "partial_update" => table.update_row(
                        &store,
                        &TableHandle::Int(1),
                        &old,
                        &[Datum::Int(1), Datum::Int(3)],
                        update_record_opt(false, ctx.ignore_err(), &ctx),
                        &ctx,
                    ),
                    "conflicts" => {
                        let checked = crate::batch_checker::get_keys_need_check(
                            &ctx,
                            &table,
                            None,
                            false,
                            std::iter::once(candidate.as_slice()),
                        )
                        .unwrap();
                        checked[0]
                            .unique_keys
                            .iter()
                            .try_for_each(|uk| table.get_key_in_txn(&store, &uk.new_key).map(|_| ()))
                    }
                    _ => unreachable!(),
                };
                match result {
                    Ok(()) => failures.push(format!("{operation}: swallowed {error:?}")),
                    Err(actual) => match (actual, &error) {
                        (tidb_table::tables::KvTableError::Storage(actual), expected)
                            if actual == *expected => {}
                        (actual, expected) => {
                            failures.push(format!("{operation}: {actual:?}, expected {expected:?}"))
                        }
                    },
                }
                buffer.restore(checkpoint);
                assert_eq!(
                    buffer.snapshot(),
                    [(key(b"earlier"), Some(b"keep".to_vec()))]
                );
                if table.indexes().len() != before {
                    failures.push(format!("{operation}: failed backfill published its index"));
                }
                assert_eq!(
                    table
                        .read_row(
                            &*crate::statement_store(&ctx),
                            &TableHandle::Int(1),
                            &tidb_table::tables::RowDecodeContext::for_query(&ctx),
                        )
                        .unwrap(),
                    Some(old.to_vec())
                );
            }
        }
        assert!(failures.is_empty(), "{}", failures.join("\n"));
    }
