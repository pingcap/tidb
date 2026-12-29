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

//! One batch of Go's transactional ADD INDEX reorganization, over this
//! table's storage bound to the batch's own transaction:
//! `addIndexTxnWorker.BackfillData` (`pkg/ddl/index.go`) writes the entries
//! of a range of rows into the index, and `mergeIndexWorker.BackfillData`
//! (`pkg/ddl/index_merge_tmp.go`) replays a range of the temporary index
//! into it. `getTableRange` (`pkg/ddl/reorg.go`) bounds the rows.
//!
//! The table is built with the index being added as an ordinary member, so
//! its keys are the index's own (Go's `FromBackfill` writes the real key).

use std::collections::HashMap;

use tidb_kv::Key;
use tidb_store_driver_txn::txn_error::extract_key_exists_err_from_index;

use tidb_table::tables::index_entries::{convert_handle, handle_of_index_value};
use tidb_table::tables::{Index, TableCommon, KvTableError, RowDecodeContext, TableHandle};
use tidb_tablecodec::{TEMP_INDEX_KEY_TYPE_DELETE, TEMP_INDEX_KEY_TYPE_MERGE};

#[cfg(test)]
mod merge_tests;

pub use crate::backfilling::ReorgBatch;

/// Go `GetRangeEndKey`: the key past the last record in `[start, end)` at
/// this storage's snapshot, `start.Next()` when there is none, so a backfill
/// task does not chase rows written after it was cut.
pub fn get_range_end_key(
    store: &dyn tidb_kv::storage::TableStorage,
    start: &[u8],
    end: &[u8],
) -> Result<Vec<u8>, KvTableError> {
    let mut iter = store.iter_reverse(Some(&Key::from_bytes(end.to_vec())), Some(&Key::from_bytes(start.to_vec())))?;
    let last = iter.valid().then(|| iter.key().as_bytes().to_vec());
    iter.close();
    Ok(Key::from(last.as_deref().unwrap_or(start)).next().into_bytes())
}

/// Go `getTableRange`: the first record key of `physical_id` and the key past
/// its largest handle, at this storage's snapshot. `None` for an empty
/// physical table.
pub fn get_table_range(
    store: &dyn tidb_kv::storage::TableStorage,
    table: &str,
    physical_id: i64,
) -> Result<Option<(Vec<u8>, Vec<u8>)>, tidb_terror::MysqlError> {
    let prefix = tidb_tablecodec::table_key::gen_table_record_prefix(physical_id);
    let upper = Key::from_bytes(prefix.clone()).prefix_next();
    let start = {
        let mut iter = store
            .iter(Some(&Key::from_bytes(prefix.clone())), Some(&upper))
            .map_err(|error| index_backfill_error(error.into()))?;
        let first = iter.valid().then(|| iter.key().as_bytes().to_vec());
        iter.close();
        first
    };
    let Some(start) = start else {
        tidb_ddl_logutil::ddl_logger().info(
            "get noop table range",
            &[
                tidb_log::Field::string("table", table),
                tidb_log::Field::new("table/partition ID", tidb_log::Value::I64(physical_id)),
                tidb_log::Field::string("start key", ""),
                tidb_log::Field::string("end key", ""),
                tidb_log::Field::new("is empty table", tidb_log::Value::Bool(true)),
            ],
        );
        return Ok(None);
    };
    let last = {
        let mut iter = store
            .iter_reverse(Some(&upper), Some(&Key::from_bytes(prefix)))
            .map_err(|error| index_backfill_error(error.into()))?;
        let last = iter.valid().then(|| iter.key().as_bytes().to_vec());
        iter.close();
        last
    };
    let end = Key::from(last.as_ref().unwrap_or(&start).as_slice()).next().into_bytes();
    Ok(Some((start, end)))
}

/// Go's DDL backfill (`addIndexTxnWorker.BackfillData`, the column and temp-index workers) over a [`TableCommon`].
pub trait KvTableBackfill {
    /// Go `cleanUpIndexWorker.BackfillData` for one batch of a dropped
    /// partition `physical_id`'s rows in `[start, end)`: each row's entry in
    /// every global index of `index_ids` is deleted, unless a unique entry
    /// now names a row of another partition (one written after the drop).
    /// Go also locks a unique entry it deletes; the delete is this
    /// transaction's write of the key, which conflicts with a concurrent
    /// writer of it just the same.
    fn clean_up_global_index_batch(
        &mut self,
        store: &dyn tidb_kv::storage::TableStorage,
        index_ids: &[i64],
        physical_id: i64,
        start: &[u8],
        end: &[u8],
        batch_count: usize,
        decode_context: &RowDecodeContext,
    ) -> Result<ReorgBatch, KvTableError>;

    /// Go `addIndexTxnWorker.BackfillData` for one batch of `physical_id`'s
    /// rows in `[start, end)`: at most `batch_count` records, one for each
    /// row and index of `index_ids` (`fetchRowColVals`), the unique ones
    /// checked against what the index already holds (`batchCheckUniqueKey`:
    /// an entry naming the same row is skipped, another row's is a
    /// duplicate), and every other entry written.
    fn backfill_index_batch(
        &mut self,
        store: &dyn tidb_kv::storage::TableStorage,
        index_ids: &[i64],
        physical_id: i64,
        start: &[u8],
        end: &[u8],
        batch_count: usize,
        decode_context: &RowDecodeContext,
    ) -> Result<ReorgBatch, KvTableError>;

    /// Go `mergeIndexWorker.BackfillData` for one batch of the temporary
    /// index range `[start, end)` of `index_id` (`fetchTempIndexVals`,
    /// `batchCheckTemporaryUniqueKey`): each surviving operation is replayed
    /// on the index key and the temporary key removed.
    fn merge_temp_index_batch(
        &mut self,
        store: &dyn tidb_kv::storage::TableStorage,
        index_id: i64,
        physical_id: i64,
        start: &[u8],
        end: &[u8],
        batch_count: usize,
    ) -> Result<ReorgBatch, KvTableError>;

    /// Go `tablecodec.EncodeRecordKey` of `handle` under `physical_id`.
    fn record_key_of(&self, physical_id: i64, handle: &TableHandle) -> Vec<u8>;

    /// Go `updateColumnWorker.BackfillData`: one batch of a MODIFY COLUMN's
    /// row rewrite over `[start, end)`. Each row not yet carrying the
    /// changing column (DML writes it once the column exists) gets the old
    /// column's value cast into it (`getRowRecord`) and is written back. The
    /// changing column is the non-public column at offset `changing` of
    /// Go `TableCommon.Columns`; the old one the public column at
    /// `old_offset`.
    ///
    /// A cast failure is the job's error (`reformatErrors`); a warning is
    /// counted by code. `cast_context` is the job's reorganization context.
    #[allow(clippy::too_many_arguments)]
    fn update_column_batch(
        &mut self,
        store: &dyn tidb_kv::storage::TableStorage,
        old_offset: usize,
        changing: usize,
        start: &[u8],
        end: &[u8],
        batch_count: usize,
        decode_context: &RowDecodeContext,
        cast_context: &dyn tidb_tblctx::MutateContext,
    ) -> Result<ReorgBatch, KvTableError>;
}

/// Go `testCheckReorgTimeout` (`ddl/column.go`): `MockReorgTimeoutInOneRegion`
/// times out once.
pub static TEST_CHECK_REORG_TIMEOUT: std::sync::atomic::AtomicI32 = std::sync::atomic::AtomicI32::new(0);

/// Go `mockNotOwnerErrOnce` (`ddl/index.go`): makes sure `notOwnerErr`
/// is only mocked once.
pub static MOCK_NOT_OWNER_ERR_ONCE: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);

/// Go `baseIndexWorker.getIndexRecord`'s `MockGetIndexRecordErr`: the
/// row's index record fails to decode, or the worker is no longer the
/// owner once.
fn mock_get_index_record_err(index: &Index, handle: &TableHandle) -> Option<KvTableError> {
    use std::sync::atomic::Ordering::SeqCst;
    let once = |from: u32, to: u32| MOCK_NOT_OWNER_ERR_ONCE.compare_exchange(from, to, SeqCst, SeqCst).is_ok();
    let mut failure = None;
    tidb_failpoint::inject("github.com/pingcap/tidb/pkg/ddl/MockGetIndexRecordErr", |val| {
        let Some(val) = val.as_string() else { return };
        let name = index.read().name.original().to_owned();
        failure = match val.as_str() {
            "cantDecodeRecordErr" => Some(tidb_dbterror::ERR_CANT_DECODE_RECORD.gen_with_stack_by_args(&[
                "index".to_owned().into(),
                "mock can't decode record error".to_owned().into(),
            ])),
            "modifyColumnNotOwnerErr" if name == "_Idx$_idx_0" && handle.int_value() == Some(7168) && once(0, 1) => {
                Some(tidb_dbterror::ERR_NOT_OWNER.gen_with_stack_by_args(&[]))
            }
            // For the case of the old TiDB version(do not exist the element
            // information) is upgraded to the new TiDB version. First step,
            // we need to exit "addPhysicalTableIndex".
            "addIdxNotOwnerErr" if name == "idx2" && handle.int_value() == Some(6144) && once(1, 2) => {
                Some(tidb_dbterror::ERR_NOT_OWNER.gen_with_stack_by_args(&[]))
            }
            _ => None,
        };
    });
    failure.map(|error| KvTableError::Mysql(tidb_terror::MysqlError::from_terror(&error)))
}

/// The rows of one batch with their record keys.
type Rows = Vec<(Vec<u8>, (TableHandle, Vec<tidb_datatype::Datum>))>;

/// Go `indexRecord`: what one row files under one index.
struct IndexRecord<'a> {
    /// The row's record key.
    key: &'a [u8],
    handle: &'a TableHandle,
    index: &'a Index,
    /// What `GenIndexKVIter` makes of the record.
    entries: Vec<IndexRecordEntry>,
    /// Whether the record needs no write: the index holds it already, or the
    /// partial index's predicate excludes the row.
    skip: bool,
}

/// One step of Go's `GenIndexKVIter`.
struct IndexRecordEntry {
    key: Key,
    value: Vec<u8>,
    distinct: bool,
}

/// Go `temporaryIndexRecord`, with its original and temporary index keys.
struct TemporaryIndexRecord {
    temp_key: Key,
    origin_key: Key,
    vals: Vec<u8>,
    skip: bool,
    delete: bool,
    distinct: bool,
    /// A global index's partition included.
    handle: tidb_kv::Handle,
}

fn indexes_by_id(table: &TableCommon, index_ids: &[i64]) -> Result<Vec<Index>, KvTableError> {
    index_ids
        .iter()
        .map(|index_id| {
            table
                .indexes()
                .iter()
                .find(|index| index.read().id == *index_id)
                .cloned()
                .ok_or_else(|| KvTableError::Decode(format!("index {index_id} is not on the table")))
        })
        .collect()
}

/// Go `baseIndexWorker.fetchRowColVals`' scan: the rows whose records of
/// `indexes` indexes fill a batch of `batch_cnt`.
fn fetch_rows(
    table: &TableCommon,
    store: &dyn tidb_kv::storage::TableStorage,
    indexes: usize,
    start: &[u8],
    end: &[u8],
    batch_cnt: usize,
    decode_context: &RowDecodeContext,
) -> Result<(Rows, ReorgBatch), KvTableError> {
    let decoder = table.row_decoder_writable(decode_context)?;
    crate::backfilling::iterate_snapshot_keys(
        store,
        start,
        end,
        batch_cnt.div_ceil(indexes),
        "iterateSnapshotKeys in baseIndexWorker fetchRowColVals",
        |key, value| decoder.decode_record(key, value),
    )
}

/// Go `baseIndexWorker.fetchRowColVals`' records: one for each row and
/// index, a partial index's excluded rows included (`getIndexRecord`).
fn get_index_records<'a>(
    table: &TableCommon,
    indexes: &'a [Index],
    rows: &'a Rows,
    physical_id: i64,
    decode_context: &RowDecodeContext,
) -> Result<Vec<IndexRecord<'a>>, KvTableError> {
    let zone = decode_context.zone();
    let mut idx_records = Vec::with_capacity(rows.len() * indexes.len());
    for (key, (handle, row)) in rows {
        for index in indexes {
            let mut record = IndexRecord { key, handle, index, entries: Vec::new(), skip: false };
            if table.index_condition_holds(index, row, zone)? {
                if let Some(error) = mock_get_index_record_err(index, handle) {
                    return Err(error);
                }
                for entry in table.index_entries_for_write(index, row, handle, physical_id, zone)? {
                    let value =
                        table.gen_index_value(index, &entry.values, row, handle, entry.distinct, physical_id, zone)?;
                    record.entries.push(IndexRecordEntry { key: Key::from_bytes(entry.key), value, distinct: entry.distinct });
                }
            } else {
                record.skip = true;
            }
            idx_records.push(record);
        }
    }
    Ok(idx_records)
}

/// Go `addIndexTxnWorker.batchCheckUniqueKey`:
/// 1. unique-key/primary-key is duplicate and the handle is equal, skip it.
/// 2. unique-key/primary-key is duplicate and the handle is not equal, return
///    duplicate error.
/// 3. non-unique-key is duplicate, skip it.
fn batch_check_unique_key(
    table: &TableCommon,
    store: &dyn tidb_kv::storage::TableStorage,
    idx_records: &mut [IndexRecord<'_>],
    physical_id: i64,
) -> Result<(), KvTableError> {
    let unique = |record: &IndexRecord<'_>| !record.skip && record.index.read().unique;
    let unique_batch_keys: Vec<Key> = idx_records
        .iter()
        .filter(|record| unique(record))
        .flat_map(|record| record.entries.iter().map(|entry| entry.key.clone()))
        .collect();
    let batch_vals = store.batch_get(&unique_batch_keys)?;
    // The batch's own keys may be duplicate too: the values the ones not
    // found are about to have.
    let mut filed: HashMap<&Key, &[u8]> = HashMap::new();
    for record in idx_records {
        if !unique(record) {
            continue;
        }
        let IndexRecord { handle, index, entries, skip, .. } = record;
        *skip = true;
        for entry in &*entries {
            match batch_vals.get(&entry.key).map(Vec::as_slice).or_else(|| filed.get(&entry.key).copied()) {
                Some(value) => {
                    if entry.distinct {
                        check_handle_exists(table, index, &entry.key, value, handle, physical_id)?;
                    }
                }
                None => {
                    *skip = false;
                    if entry.distinct {
                        filed.insert(&entry.key, &entry.value);
                    }
                }
            }
        }
    }
    Ok(())
}

/// Go `addIndexTxnWorker.checkHandleExists`: whether the entry already there
/// is another row's. A global index's names its partition too, since
/// partitions number rows on their own.
fn check_handle_exists(
    table: &TableCommon,
    index: &Index,
    key: &Key,
    value: &[u8],
    handle: &TableHandle,
    physical_id: i64,
) -> Result<(), KvTableError> {
    let stored = handle_of_index_value(value)?;
    let has_been_back_filled =
        convert_handle(&stored) == *handle && stored.partition_id().unwrap_or(physical_id) == physical_id;
    if has_been_back_filled {
        return Ok(());
    }
    Err(KvTableError::Mysql(tidb_terror::MysqlError::from_terror(&crate::reorg_errors::gen_key_exists_err(
        key.as_bytes(),
        value,
        &index.read(),
        &table.read_meta(),
    ))))
}

/// Go `fetchTempIndexVals`: the operations of at least `batch_cnt` records
/// on the original index, a key's whole history together.
fn fetch_temp_index_vals(
    store: &dyn tidb_kv::storage::TableStorage,
    index: &Index,
    start: &[u8],
    end: &[u8],
    batch_cnt: usize,
) -> Result<(Vec<TemporaryIndexRecord>, ReorgBatch), KvTableError> {
    let decode_error = |error: tidb_tablecodec::TableIndexError| KvTableError::Decode(format!("{error:?}"));
    let mut records: Vec<TemporaryIndexRecord> = Vec::new();
    let mut batch = ReorgBatch::default();
    let mut slow = crate::backfilling::SlowIteration::start("iterate temporary index in merge process");
    let mut iter = store.iter(Some(&Key::from(start)), Some(&Key::from(end)))?;
    while iter.valid() {
        slow.next();
        let key = iter.key().clone();
        if key.as_bytes() >= end || records.len() >= batch_cnt {
            break;
        }
        let mut elements = tidb_tablecodec::decode_temp_index_value_refs(iter.value()).map_err(decode_error)?;
        batch.scanned += elements.len() as u64;
        // Go `decodeTempIndexHandleFromIndexKV`, before `FilterOverwritten`:
        // an element without a handle in its value names the row through the
        // key or the original index value.
        for element in &mut elements {
            if element.handle.is_none() {
                element.handle = Some(
                    tidb_tablecodec::decode_index_handle(key.as_bytes(), element.value, index.column_offsets.len())
                        .map_err(decode_error)?
                        .ok_or_else(|| KvTableError::Decode("temporary entry names no row".to_owned()))?,
                );
            }
        }
        let mut origin_key = key.as_bytes().to_vec();
        tidb_tablecodec::temp_index_key_to_index_key(&mut origin_key).map_err(decode_error)?;
        let origin_key = Key::from_bytes(origin_key);
        // Extract the operations on the original index and replay them later.
        for element in tidb_tablecodec::filter_overwritten_temp_index_values(elements) {
            if element.key_version == TEMP_INDEX_KEY_TYPE_MERGE || element.key_version == TEMP_INDEX_KEY_TYPE_DELETE {
                // For 'm' version kvs, they are double-written.
                // For 'd' version kvs, they are written before reorg
                // (delete-only or write-only) and can be dropped safely.
                continue;
            }
            records.push(TemporaryIndexRecord {
                temp_key: key.clone(),
                origin_key: origin_key.clone(),
                vals: if element.delete { Vec::new() } else { element.value.to_vec() },
                skip: false,
                delete: element.delete,
                distinct: !element.delete && tidb_tablecodec::index_kv_is_unique(element.value),
                handle: element.handle.expect("decoded before FilterOverwritten"),
            });
        }
        batch.next_key = key.next().into_bytes();
        iter.next()?;
    }
    iter.close();
    batch.done = records.is_empty();
    if batch.done {
        batch.next_key = end.to_vec();
    }
    Ok((records, batch))
}

/// Go `batchCheckTemporaryUniqueKey`.
fn batch_check_temporary_unique_key(
    table: &TableCommon,
    store: &dyn tidb_kv::storage::TableStorage,
    index: &Index,
    physical_id: i64,
    records: &mut [TemporaryIndexRecord],
) -> Result<(), KvTableError> {
    if !index.read().unique {
        // non-unique key need no check, just overwrite it, because in most
        // case, backfilling indices is not exists.
        return Ok(());
    }
    let origin_idx_keys: Vec<Key> = records.iter().map(|record| record.origin_key.clone()).collect();
    let mut batch_vals = store.batch_get(&origin_idx_keys)?;
    for (key, record) in origin_idx_keys.iter().zip(records) {
        match batch_vals.get(key) {
            // Found a value in the original index key.
            Some(value) => {
                let match_deleted = check_temp_index_key(table, store, index, physical_id, record, value)?;
                if match_deleted {
                    // Delete from batchVals to prevent false-positive duplicate detection.
                    batch_vals.remove(key);
                }
            }
            // The keys may also be duplicate, so the not found key is
            // backfilled into the map.
            None if record.distinct => {
                batch_vals.insert(key.clone(), record.vals.clone());
            }
            None => {}
        }
    }
    Ok(())
}

/// Go `checkTempIndexKey`: whether the deletion `record` replays matches the
/// value the original index has under its key.
fn check_temp_index_key(
    table: &TableCommon,
    store: &dyn tidb_kv::storage::TableStorage,
    index: &Index,
    physical_id: i64,
    record: &mut TemporaryIndexRecord,
    origin_idx_val: &[u8],
) -> Result<bool, KvTableError> {
    if !record.delete {
        if record.distinct && origin_idx_val != record.vals {
            let duplicate = extract_key_exists_err_from_index(
                record.origin_key.as_bytes(),
                origin_idx_val,
                &table.meta().read(),
                index.read().id,
            );
            return Err(KvTableError::Mysql(tidb_terror::MysqlError::from_terror(
                &tidb_kv::kv_errors::ERR_KEY_EXISTS.fast_gen_by_args(&[duplicate.value.into(), duplicate.key.into()]),
            )));
        }
        // The key has been found in the original index, skip merging it.
        record.skip = true;
        return Ok(false);
    }
    // For non-distinct key, it is consist of a null value and the handle.
    // Same as the non-unique indexes, replay the delete operation on
    // non-distinct keys.
    if !tidb_tablecodec::index_kv_is_unique(origin_idx_val) {
        return Ok(false);
    }
    // For distinct index key values, prevent deleting an unexpected index KV
    // in original index.
    let owner = handle_of_index_value(origin_idx_val)?;
    if record.handle.equal(&owner) {
        return Ok(true);
    }
    // The inequality means multiple modifications happened in the same key. We
    // use the handle in origin index value to check if the row exists: Go
    // `EncodeRecordKey` reads a partition handle's row in its own partition.
    let row_key = table.record_key_of(owner.partition_id().unwrap_or(physical_id), &convert_handle(&owner));
    record.skip = match store.get(&Key::from_bytes(row_key)) {
        Ok(_) => true,
        // The row is deleted, so we can merge the delete operation to the
        // origin index.
        Err(tidb_kv::storage::StorageError::NotFound) => false,
        Err(error) => return Err(error.into()),
    };
    Ok(false)
}

impl KvTableBackfill for TableCommon {
    fn clean_up_global_index_batch(
        &mut self,
        store: &dyn tidb_kv::storage::TableStorage,
        index_ids: &[i64],
        physical_id: i64,
        start: &[u8],
        end: &[u8],
        batch_count: usize,
        decode_context: &RowDecodeContext,
    ) -> Result<ReorgBatch, KvTableError> {
        let indexes = indexes_by_id(self, index_ids)?;
        let (rows, mut batch) = fetch_rows(self, store, indexes.len(), start, end, batch_count, decode_context)?;
        let idx_records = get_index_records(self, &indexes, &rows, physical_id, decode_context)?;
        let global_index_keys: Vec<Key> = idx_records
            .iter()
            .flat_map(|record| &record.entries)
            .filter(|entry| entry.distinct)
            .map(|entry| entry.key.clone())
            .collect();
        let found = store.batch_get(&global_index_keys)?;
        for idx_record in idx_records {
            batch.scanned += 1;
            if idx_record.skip {
                continue;
            }
            // Count records with empty arrays as processed even though they
            // have no index keys to delete.
            let mut cleaned = idx_record.entries.is_empty();
            for entry in idx_record.entries {
                if let Some(value) = found.get(&entry.key) {
                    // Only delete if it is from the partition it was read from.
                    let stored = tidb_tablecodec::decode_handle_in_index_value(value)
                        .map_err(|error| KvTableError::Decode(format!("{error:?}")))?;
                    if matches!(&stored, Some(tidb_kv::Handle::Partition(stored)) if stored.partition_id() != physical_id) {
                        continue;
                    }
                }
                // Delete only the checked element, not the original array:
                // another element of the same row may now belong to a
                // surviving partition.
                store.delete(entry.key)?;
                cleaned = true;
            }
            batch.added += u64::from(cleaned);
        }
        Ok(batch)
    }

    fn backfill_index_batch(
        &mut self,
        store: &dyn tidb_kv::storage::TableStorage,
        index_ids: &[i64],
        physical_id: i64,
        start: &[u8],
        end: &[u8],
        batch_count: usize,
        decode_context: &RowDecodeContext,
    ) -> Result<ReorgBatch, KvTableError> {
        let indexes = indexes_by_id(self, index_ids)?;
        let (rows, mut batch) = fetch_rows(self, store, indexes.len(), start, end, batch_count, decode_context)?;
        let mut idx_records = get_index_records(self, &indexes, &rows, physical_id, decode_context)?;
        batch_check_unique_key(self, store, &mut idx_records, physical_id)?;
        tidb_failpoint::inject_call(
            "github.com/pingcap/tidb/pkg/ddl/addIndexTxnWorkerBackfillData",
            &mut idx_records.len(),
        );
        for idx_record in idx_records {
            batch.scanned += 1;
            if idx_record.skip {
                continue;
            }
            // We need to add this lock to make sure pessimistic transaction
            // can realize this operation.
            if batch.locks.last().is_none_or(|last| last != idx_record.key) {
                batch.locks.push(idx_record.key.to_vec());
            }
            for entry in idx_record.entries {
                store.set(entry.key, entry.value)?;
            }
            batch.added += 1;
        }
        Ok(batch)
    }

    fn merge_temp_index_batch(
        &mut self,
        store: &dyn tidb_kv::storage::TableStorage,
        index_id: i64,
        physical_id: i64,
        start: &[u8],
        end: &[u8],
        batch_count: usize,
    ) -> Result<ReorgBatch, KvTableError> {
        let index = &indexes_by_id(self, &[index_id])?[0];
        let (mut records, mut batch) = fetch_temp_index_vals(store, index, start, end, batch_count)?;
        batch_check_temporary_unique_key(self, store, index, physical_id, &mut records)?;
        for record in records {
            // Retire processed temp history even when the normal index needs no
            // update. A surviving delete marker could hide a later normal entry
            // for the same handle.
            store.delete(record.temp_key)?;
            if record.skip {
                continue;
            }
            if record.delete {
                store.delete(record.origin_key)?;
            } else {
                store.set(record.origin_key, record.vals)?;
            }
            tidb_failpoint::inject_call("github.com/pingcap/tidb/pkg/ddl/mockDMLExecutionMergingInTxn", &mut ());
            batch.added += 1;
        }
        Ok(batch)
    }

    fn record_key_of(&self, physical_id: i64, handle: &TableHandle) -> Vec<u8> {
        let handle = match handle {
            TableHandle::Int(value) => tidb_tablecodec::table_key::RecordHandle::Int(*value),
            TableHandle::Common(bytes) => {
                tidb_tablecodec::table_key::RecordHandle::Common(bytes.clone())
            }
        };
        tidb_tablecodec::table_key::encode_row_key_with_handle(physical_id, &handle)
    }

    #[allow(clippy::too_many_arguments)]
    fn update_column_batch(
        &mut self,
        store: &dyn tidb_kv::storage::TableStorage,
        old_offset: usize,
        changing: usize,
        start: &[u8],
        end: &[u8],
        batch_count: usize,
        decode_context: &RowDecodeContext,
        cast_context: &dyn tidb_tblctx::MutateContext,
    ) -> Result<ReorgBatch, KvTableError> {
        let target = self
            .deletable_columns()
            .get(changing)
            .filter(|column| column.read().state != tidb_model::SchemaState::PUBLIC)
            .ok_or_else(|| {
                KvTableError::Decode("the changing column is not on the table".to_owned())
            })?
            .clone();
        let old_name = self
            .columns()
            .get(old_offset)
            .ok_or_else(|| {
                KvTableError::Decode("the modified column is not on the table".to_owned())
            })?
            .read()
            .name
            .original()
            .to_owned();
        let zone = decode_context.zone().clone();
        let decoder = self.row_decoder_writable(decode_context)?;
        let types: std::collections::BTreeMap<i64, tidb_datatype::FieldType> = self
            .deletable_columns()
            .iter()
            .filter(|column| column.read().state != tidb_model::SchemaState::PUBLIC)
            .map(|column| (column.read().id, column.read().field_type.clone()))
            .collect();
        let (rows, mut batch) = crate::backfilling::iterate_snapshot_keys(
            store,
            start,
            end,
            batch_count,
            "iterateSnapshotKeys in updateColumnWorker fetchRowColVals",
            |_, value| Ok(value.to_vec()),
        )?;
        // Go `null` -> NOT NULL TIMESTAMP: the current timestamp stands in.
        let substitute = (self.columns()[old_offset].read().field_type.code()
            != tidb_datatype::FieldTypeCode::Timestamp)
            .then(|| tidb_table::tables::null_timestamp_substitute(&target.read().field_type, cast_context))
            .flatten();
        // Go `newBackfillCtx(..., isUpdateColumn: true)`: only a strict mode
        // refuses a zero number for a date.
        let flags = cast_context
            .reorg_type_flags_with_sql_mode()
            .with_ignore_zero_date_err(!cast_context.strict_sql_mode());
        let checksum_needed =
            tidb_vardef::ENABLE_ROW_LEVEL_CHECKSUM.load(std::sync::atomic::Ordering::SeqCst);
        let statement_warnings = cast_context.take_warnings();
        let mut warnings: Vec<(u16, String, i64)> = Vec::new();
        let mut failure = None;
        for (key, value) in rows {
            batch.scanned += 1;
            // Go `getRowRecord`'s `DecodeTheExistedColumnMap`.
            let (handle, public_row) = decoder.decode_record(&key, &value).map_err(cant_decode_column)?;
            let stored = tidb_tablecodec::decode_table_row_to_map(&value, &types, Some(&zone))
                .map_err(|error| cant_decode_column(KvTableError::Decode(format!("{error:?}"))))?;
            // Go: "The column is already added by update or insert
            // statement, skip it."
            if stored.contains_key(&target.read().id) {
                continue;
            }
            let mut old_value = public_row
                .get(old_offset)
                .cloned()
                .unwrap_or(tidb_datatype::Datum::Null);
            if let (true, Some(substitute)) = (old_value.is_null(), substitute.as_ref()) {
                old_value = substitute.clone();
            }
            let converted = match tidb_table::column::cast_table_value_with_flags(
                old_value.clone(),
                &target.read().field_type,
                target.read().name.original(),
                cast_context,
                flags,
                false,
            ) {
                Ok(converted) => converted,
                Err(error) => {
                    let reported = error.to_mysql_error();
                    failure = Some(KvTableError::Mysql(
                        crate::reorg_errors::reformat_errors(reported, &old_name, &old_value),
                    ));
                    break;
                }
            };
            if let Some(warning) = cast_context.take_warnings().into_iter().next() {
                let warning = crate::reorg_errors::reformat_errors(
                    tidb_terror::MysqlError::sql_error(warning.code(), warning.message()),
                    &old_name,
                    &old_value,
                );
                match warnings
                    .iter_mut()
                    .find(|(seen, _, _)| *seen == warning.code)
                {
                    Some((_, _, count)) => *count += 1,
                    None => warnings.push((warning.code, warning.message, 1)),
                }
            }
            // Go `getRowRecord`'s `MockReorgTimeoutInOneRegion`: the row
            // with handle 3000 fails its batch once with
            // `ErrWaitReorgTimeout`.
            let mut timed_out = false;
            tidb_failpoint::inject("github.com/pingcap/tidb/pkg/ddl/MockReorgTimeoutInOneRegion", |val| {
                timed_out = val.as_bool() == Some(true)
                    && handle.int_value() == Some(3000)
                    && TEST_CHECK_REORG_TIMEOUT
                        .compare_exchange(0, 1, std::sync::atomic::Ordering::SeqCst, std::sync::atomic::Ordering::SeqCst)
                        .is_ok();
            });
            if timed_out {
                failure = Some(KvTableError::Mysql(tidb_terror::MysqlError::from_terror(
                    &tidb_dbterror::ERR_WAIT_REORG_TIMEOUT.gen_with_stack_by_args(&[]),
                )));
                break;
            }
            // The row as Go re-encodes it: every column it has, each at its
            // offset, with the changing column's value added.
            // A non-public column the raw row lacks stays absent (Go's
            // `rowMap` holds only the existing columns), so it keeps reading
            // its origin default.
            let mut write_row = public_row;
            write_row.resize(self.deletable_columns().len(), tidb_datatype::Datum::Null);
            let mut absent = Vec::new();
            for (offset, column) in self.deletable_columns().iter().enumerate() {
                if column.read().state == tidb_model::SchemaState::PUBLIC {
                    continue;
                }
                if offset == changing {
                    write_row[offset] = converted.clone();
                } else if let Some(value) = stored.get(&column.read().id) {
                    write_row[offset] = value.clone();
                } else {
                    absent.push(column.read().id);
                }
            }
            // Go `updateColumnWorker`: the reorg context's row encoder, and
            // the checksum when `vardef.EnableRowLevelChecksum` was on as
            // the worker started.
            let row_encoding = tidb_tblctx::RowEncodingConfig {
                is_row_level_checksum_enabled: checksum_needed,
                row_format_v2: cast_context.row_encoding_config().row_format_v2,
            };
            let encoded = self.encode_row_value_omitting(&write_row, &absent, &zone, row_encoding, &handle)?;
            store.set(Key::from_bytes(key), encoded)?;
            batch.added += 1;
        }
        for warning in statement_warnings {
            cast_context.append_sql_warn(warning);
        }
        if let Some(failure) = failure {
            return Err(failure);
        }
        batch.warnings = warnings;
        Ok(batch)
    }
}


/// Go `ErrCantDecodeRecord` for a row a column rewrite cannot decode.
fn cant_decode_column(error: KvTableError) -> KvTableError {
    KvTableError::Mysql(tidb_terror::MysqlError::from_terror(
        &tidb_dbterror::ERR_CANT_DECODE_RECORD
            .gen_with_stack_by_args(&["column".into(), error.into_mysql_error().error_string().into()]),
    ))
}

/// The error a failed backfill batch reports (Go `addIndexTxnWorker`): a
/// duplicate index name as `ErrDupKeyName`, every other row-write failure as
/// the table layer raises it.
#[must_use]
pub fn index_backfill_error(error: KvTableError) -> tidb_terror::MysqlError {
    error.into_mysql_error()
}

/// Go `common.KvPair` from `writeOneKV`, grouped by its target index.
pub struct IndexKV {
    /// Go `index.Meta().ID`.
    pub index_id:i64,
    /// Go `KvPair.Key`.
    pub key:Vec<u8>,
    /// Go `KvPair.Val`.
    pub value:Vec<u8>,
    /// Go `KvPair.RowID`, the encoded table handle.
    pub row_id:Vec<u8>,
}
/// Go `writeChunk`'s work on one row (`writeOneKV` for each index): the KVs of
/// `handle`'s row for each index of `index_ids`, with the same index codecs as
/// table writes, appended to `entries`. A partial index takes the rows its
/// condition holds for, which `skip_conditions` says are all.
pub fn encode_index_kvs(
    table: &TableCommon,
    index_ids: &[i64],
    physical_id: i64,
    (handle, row): (&TableHandle, &[tidb_datatype::Datum]),
    skip_conditions: bool,
    zone: &tidb_datatype::SessionTimeZone,
    entries: &mut Vec<IndexKV>,
) -> Result<(), KvTableError> {
    let row_id = match handle {
        TableHandle::Int(value) => {
            let mut bytes = Vec::new();
            tidb_codec::encode_int(&mut bytes, *value);
            bytes
        }
        TableHandle::Common(bytes) => bytes.clone(),
    };
    for index_id in index_ids {
        let index = table
            .indexes()
            .iter()
            .find(|index| index.read().id == *index_id)
            .ok_or_else(|| KvTableError::Decode(format!("index {index_id} is not on the table")))?;
        if !skip_conditions && !table.index_condition_holds(index, row, zone)? {
            continue;
        }
        for entry in table.index_entries_for_write(index, row, handle, physical_id, zone)? {
            let value = table.gen_index_value(index, &entry.values, row, handle, entry.distinct, physical_id, zone)?;
            entries.push(IndexKV { index_id: *index_id, key: entry.key, value, row_id: row_id.clone() });
        }
    }
    Ok(())
}
