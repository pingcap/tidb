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

use tidb_table::tables::index_entries::convert_handle;
use tidb_table::tables::row_decoder::RowDecoder;
use tidb_table::tables::{Index, TableCommon, KvTableError, RowDecodeContext, TableHandle};

/// Go `TempIndexKeyTypeMerge`: a double write made after the backfill.
const TEMP_INDEX_KEY_TYPE_MERGE: u8 = b'm';
/// Go `TempIndexKeyTypeDelete`: written in the delete-only state.
const TEMP_INDEX_KEY_TYPE_DELETE: u8 = b'd';

pub use crate::backfilling::ReorgBatch;

/// Go `kv.Key.Next`.
/// The decoder Go's `fetchRowColVals` decodes a batch's records with: every
/// column of the table's current shape.
pub(crate) fn reorg_row_decoder(
    table: &TableCommon,
    context: &RowDecodeContext,
) -> Result<RowDecoder, KvTableError> {
    RowDecoder::for_table_read(
        table.columns_arc().clone(),
        table.pk_handle_offset(),
        table.common_handle_offsets().to_vec(),
        table.common_handle_prefix_lengths().to_vec(),
        None,
        table.use_new_collation(),
        context.clone(),
    )
}

fn key_next(key: &[u8]) -> Vec<u8> {
    let mut next = key.to_vec();
    next.push(0);
    next
}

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
    Ok(key_next(last.as_deref().unwrap_or(start)))
}

/// Go's DDL backfill (`addIndexTxnWorker.BackfillData`, the column and temp-index workers) over a [`TableCommon`].
pub trait KvTableBackfill {
    /// Go `getTableRange`: the first record key of `physical_id` and the key
    /// past its largest handle, at this storage's snapshot. `None` for an
    /// empty physical table.
    fn physical_record_range(
        &mut self,
        store: &dyn tidb_kv::storage::TableStorage,
        physical_id: i64,
    ) -> Result<Option<(Vec<u8>, Vec<u8>)>, KvTableError>;

    /// Go `fetchRowColVals` over `[start, end)` (`iterateSnapshotKeys`): at
    /// most `batch_count` decoded rows, with the batch's next key and whether
    /// the range is exhausted (`getNextKey`).
    #[allow(clippy::type_complexity)]
    fn fetch_reorg_rows(
        &mut self,
        store: &dyn tidb_kv::storage::TableStorage,
        start: &[u8],
        end: &[u8],
        batch_count: usize,
        decode_context: &RowDecodeContext,
    ) -> Result<
        (
            Vec<(Vec<u8>, TableHandle, Vec<tidb_datatype::Datum>)>,
            ReorgBatch,
        ),
        KvTableError,
    >;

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
    /// rows in `[start, end)`: at most `batch_count` rows decoded
    /// (`fetchRowColVals`), the unique ones checked against what the index
    /// already holds (`batchCheckUniqueKey`: an entry naming the same row is
    /// skipped, another row's is a duplicate), and every other entry written.
    fn backfill_index_batch(
        &mut self,
        store: &dyn tidb_kv::storage::TableStorage,
        index_id: i64,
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

    /// Go `ExtractKeyExistsErrFromIndex`'s value text: the index key's
    /// values.
    fn duplicate_text_of_key(&self, index: &Index, key: &[u8]) -> String;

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

impl KvTableBackfill for TableCommon {
    fn physical_record_range(
        &mut self,
        store: &dyn tidb_kv::storage::TableStorage,
        physical_id: i64,
    ) -> Result<Option<(Vec<u8>, Vec<u8>)>, KvTableError> {
        let prefix = tidb_tablecodec::table_key::gen_table_record_prefix(physical_id);
        let upper = Key::from_bytes(prefix.clone()).prefix_next();
        let start = {
            let mut iter = store
                .iter(Some(&Key::from_bytes(prefix.clone())), Some(&upper))?;
            let first = iter.valid().then(|| iter.key().as_bytes().to_vec());
            iter.close();
            first
        };
        let Some(start) = start else {
            return Ok(None);
        };
        let last = {
            let mut iter = store
                .iter_reverse(Some(&upper), Some(&Key::from_bytes(prefix)))?;
            let last = iter.valid().then(|| iter.key().as_bytes().to_vec());
            iter.close();
            last
        };
        let end = last.map_or_else(|| key_next(&start), |last| key_next(&last));
        Ok(Some((start, end)))
    }

    #[allow(clippy::type_complexity)]
    fn fetch_reorg_rows(
        &mut self,
        store: &dyn tidb_kv::storage::TableStorage,
        start: &[u8],
        end: &[u8],
        batch_count: usize,
        decode_context: &RowDecodeContext,
    ) -> Result<
        (
            Vec<(Vec<u8>, TableHandle, Vec<tidb_datatype::Datum>)>,
            ReorgBatch,
        ),
        KvTableError,
    > {
        let decoder = reorg_row_decoder(self, decode_context)?;
        let mut rows: Vec<(Vec<u8>, TableHandle, Vec<tidb_datatype::Datum>)> = Vec::new();
        let mut task_done = false;
        let mut read_bytes = 0u64;
        {
            let mut iter = store.iter(
                Some(&Key::from_bytes(start.to_vec())),
                Some(&Key::from_bytes(end.to_vec())),
            )?;
            loop {
                if !iter.valid() {
                    task_done = true;
                    break;
                }
                if rows.len() >= batch_count {
                    break;
                }
                let key = iter.key().as_bytes().to_vec();
                if key.as_slice() >= end {
                    task_done = true;
                    break;
                }
                read_bytes += (key.len() + iter.value().len()) as u64;
                let (handle, row) = decoder.decode_record(&key, iter.value())?;
                rows.push((key, handle, row));
                iter.next()?;
            }
            iter.close();
        }
        if rows.is_empty() {
            task_done = true;
        }
        let next_key = if task_done {
            end.to_vec()
        } else {
            key_next(&rows.last().expect("a full batch has rows").0)
        };
        let batch = ReorgBatch {
            next_key,
            done: task_done,
            read_bytes,
            ..ReorgBatch::default()
        };
        Ok((rows, batch))
    }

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
        let indexes = index_ids
            .iter()
            .map(|index_id| {
                self.indexes()
                    .iter()
                    .find(|index| index.read().id == *index_id)
                    .cloned()
                    .ok_or_else(|| {
                        KvTableError::Decode(format!("index {index_id} is not on the table"))
                    })
            })
            .collect::<Result<Vec<_>, _>>()?;
        let zone = decode_context.zone().clone();
        let (rows, mut batch) = self.fetch_reorg_rows(store, start, end, batch_count, decode_context)?;
        for (_, handle, row) in &rows {
            for index in &indexes {
                batch.scanned += 1;
                let entries = self.index_entries_for_write(index, row, handle, physical_id, &zone)?;
                // Go counts a record with an empty array as processed even
                // though it has no index keys to delete; otherwise a record
                // counts once one of its entries is deleted.
                let mut cleaned = entries.is_empty();
                for entry in entries {
                    let key = Key::from_bytes(entry.key);
                    if entry.distinct {
                        match store.get(&key) {
                            Ok(value) if !value.is_empty() => {
                                let stored = tidb_tablecodec::decode_handle_in_index_value(&value)
                                    .map_err(|error| KvTableError::Decode(format!("{error:?}")))?;
                                if let Some(tidb_kv::Handle::Partition(stored)) = &stored {
                                    if stored.partition_id() != physical_id {
                                        continue;
                                    }
                                }
                            }
                            Ok(_) | Err(tidb_kv::storage::StorageError::NotFound) => {}
                            Err(error) => return Err(error.into()),
                        }
                    }
                    // Only the checked element: another element of the same
                    // row may now belong to a surviving partition.
                    store.delete(key)?;
                    cleaned = true;
                }
                if cleaned {
                    batch.added += 1;
                }
            }
        }
        Ok(batch)
    }

    fn backfill_index_batch(
        &mut self,
        store: &dyn tidb_kv::storage::TableStorage,
        index_id: i64,
        physical_id: i64,
        start: &[u8],
        end: &[u8],
        batch_count: usize,
        decode_context: &RowDecodeContext,
    ) -> Result<ReorgBatch, KvTableError> {
        let index = self
            .indexes()
            .iter()
            .find(|index| index.read().id == index_id)
            .cloned()
            .ok_or_else(|| KvTableError::Decode(format!("index {index_id} is not on the table")))?;
        let zone = decode_context.zone().clone();
        let (rows, mut batch) = self.fetch_reorg_rows(store, start, end, batch_count, decode_context)?;
        // Go `batchCheckUniqueKey`: the batch's distinct keys read once; a key
        // the batch itself files counts for the rows after it.
        let mut filed: HashMap<Vec<u8>, usize> = HashMap::new();
        // Go `len(idxRecords)`: one record per index entry the rows make.
        let mut idx_record_num = 0usize;
        for (row_ordinal, (row_key, handle, row)) in rows.iter().enumerate() {
            batch.scanned += 1;
            // Go `fetchRowColVals`: a row outside the partial index's
            // predicate keeps one skipped record, so it is never unique-checked
            // nor written but still counts toward the scan.
            if !self.index_condition_holds(&index, row, &zone)? {
                idx_record_num += 1;
                continue;
            }
            if let Some(error) = mock_get_index_record_err(&index, handle) {
                return Err(error);
            }
            let entries = self.index_entries_for_write(&index, row, handle, physical_id, &zone)?;
            idx_record_num += entries.len();
            let mut skip = index.read().unique;
            let mut pending = Vec::with_capacity(entries.len());
            for entry in entries {
                if index.read().unique {
                    // The row a key belongs to: a global index's entry names its
                    // partition too, since partitions number rows on their own.
                    let existing = match filed.get(&entry.key) {
                        Some(&owner) => Some((rows[owner].1.clone(), physical_id, None)),
                        None => match store.get(&Key::from_bytes(entry.key.clone())) {
                            Ok(value) if !value.is_empty() => {
                                if entry.distinct {
                                    let stored =
                                        tidb_tablecodec::decode_handle_in_index_value(&value)
                                            .map_err(|error| {
                                                KvTableError::Decode(format!("{error:?}"))
                                            })?
                                            .ok_or_else(|| {
                                                KvTableError::Decode(
                                                    "index value contains no handle".to_owned(),
                                                )
                                            })?;
                                    let partition = stored.partition_id().unwrap_or(physical_id);
                                    Some((convert_handle(&stored), partition, Some(value)))
                                } else {
                                    Some((handle.clone(), physical_id, Some(value)))
                                }
                            }
                            Ok(_) | Err(tidb_kv::storage::StorageError::NotFound) => None,
                            Err(error) => return Err(error.into()),
                        },
                    };
                    match existing {
                        Some((owner, partition, value)) if entry.distinct && (owner != *handle || partition != physical_id) => {
                            // Go `checkHandleExists`: the entry already there
                            // names the duplicate; one this batch files has
                            // the value its own row gives it.
                            let value = match value {
                                Some(value) => value,
                                None => {
                                    let (_, _, owner_row) = &rows[filed[&entry.key]];
                                    self.index_entries_for_write(&index, owner_row, &owner, physical_id, &zone)?
                                        .iter()
                                        .find(|filed| filed.key == entry.key)
                                        .map(|filed| {
                                            self.gen_index_value(
                                                &index,
                                                &filed.values,
                                                owner_row,
                                                &owner,
                                                filed.distinct,
                                                physical_id,
                                                &zone,
                                            )
                                        })
                                        .transpose()?
                                        .unwrap_or_default()
                                }
                            };
                            return Err(KvTableError::Mysql(tidb_terror::MysqlError::from_terror(
                                &crate::reorg_errors::gen_key_exists_err(
                                    &entry.key,
                                    &value,
                                    &index.read(),
                                    &self.read_meta(),
                                ),
                            )));
                        }
                        Some(_) => {}
                        None => {
                            skip = false;
                            if entry.distinct {
                                filed.insert(entry.key.clone(), row_ordinal);
                            }
                        }
                    }
                }
                pending.push(entry);
            }
            // An entry already filed for this row needs nothing; the DML
            // that filed it maintains it from here.
            if skip {
                continue;
            }
            batch.locks.push(row_key.clone());
            for entry in pending {
                let value = self.gen_index_value(
                    &index,
                    &entry.values,
                    row,
                    handle,
                    entry.distinct,
                    physical_id,
                    &zone,
                )?;
                store.set(Key::from_bytes(entry.key), value)?;
            }
            batch.added += 1;
        }
        // Go `addIndexTxnWorker.BackfillData`, after `batchCheckUniqueKey`.
        // Go's worker fetches every index's records in one batch; this one
        // backfills a single index per call, so it reports that index's.
        tidb_failpoint::inject_call(
            "github.com/pingcap/tidb/pkg/ddl/addIndexTxnWorkerBackfillData",
            &mut idx_record_num,
        );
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
        let index = self
            .indexes()
            .iter()
            .find(|index| index.read().id == index_id)
            .cloned()
            .ok_or_else(|| KvTableError::Decode(format!("index {index_id} is not on the table")))?;
        struct TempRecord {
            temp_key: Vec<u8>,
            origin_key: Vec<u8>,
            value: Vec<u8>,
            /// Go `temporaryIndexRecord.handle`, a global index's partition
            /// included.
            raw_handle: tidb_kv::Handle,
            delete: bool,
            distinct: bool,
            skip: bool,
        }
        let mut records: Vec<TempRecord> = Vec::new();
        let mut last_key: Option<Vec<u8>> = None;
        let mut scanned = 0_u64;
        {
            let mut iter = store.iter(
                Some(&Key::from_bytes(start.to_vec())),
                Some(&Key::from_bytes(end.to_vec())),
            )?;
            while iter.valid() {
                let key = iter.key().as_bytes().to_vec();
                if key.as_slice() >= end || records.len() >= batch_count {
                    break;
                }
                let mut elements = tidb_tablecodec::decode_temp_index_value_refs(iter.value())
                    .map_err(|error| KvTableError::Decode(format!("{error:?}")))?;
                scanned += elements.len() as u64;
                // Go `decodeTempIndexHandleFromIndexKV`, before `FilterOverwritten`:
                // an element without a handle in its value names the row
                // through the key or the original index value.
                for element in &mut elements {
                    if element.handle.is_none() {
                        element.handle = Some(
                            tidb_tablecodec::decode_index_handle(
                                &key,
                                element.value,
                                index.column_offsets.len(),
                            )
                            .map_err(|error| KvTableError::Decode(format!("{error:?}")))?
                            .ok_or_else(|| {
                                KvTableError::Decode("temporary entry names no row".to_owned())
                            })?,
                        );
                    }
                }
                let elements = tidb_tablecodec::filter_overwritten_temp_index_values(elements);
                let mut origin_key = key.clone();
                tidb_tablecodec::temp_index_key_to_index_key(&mut origin_key)
                    .map_err(|error| KvTableError::Decode(format!("{error:?}")))?;
                for element in elements {
                    if element.key_version == TEMP_INDEX_KEY_TYPE_MERGE
                        || element.key_version == TEMP_INDEX_KEY_TYPE_DELETE
                    {
                        continue;
                    }
                    let raw_handle = element.handle.expect("decoded before FilterOverwritten");
                    let distinct =
                        !element.delete && tidb_tablecodec::index_kv_is_unique(element.value);
                    records.push(TempRecord {
                        temp_key: key.clone(),
                        origin_key: origin_key.clone(),
                        value: if element.delete {
                            Vec::new()
                        } else {
                            element.value.to_vec()
                        },
                        raw_handle,
                        delete: element.delete,
                        distinct,
                        skip: false,
                    });
                }
                last_key = Some(key);
                iter.next()?;
            }
            iter.close();
        }
        let done = records.is_empty();
        let next_key = if done {
            end.to_vec()
        } else {
            key_next(last_key.as_deref().expect("records came from a key"))
        };
        // Go `batchCheckTemporaryUniqueKey`.
        if index.read().unique {
            let mut seen: HashMap<Vec<u8>, Option<Vec<u8>>> = HashMap::new();
            for record in &mut records {
                let original = match seen.get(&record.origin_key) {
                    Some(value) => value.clone(),
                    None => match store.get(&Key::from_bytes(record.origin_key.clone())) {
                        Ok(value) if !value.is_empty() => Some(value),
                        Ok(_) | Err(tidb_kv::storage::StorageError::NotFound) => None,
                        Err(error) => return Err(error.into()),
                    },
                };
                match original {
                    Some(original) => {
                        // Go `checkTempIndexKey`.
                        if !record.delete {
                            if record.distinct && original != record.value {
                                return Err(KvTableError::Mysql(
                                    tidb_terror::MysqlError::from_terror(
                                        &tidb_kv::kv_errors::ERR_KEY_EXISTS
                                            .fast_gen_by_args(&[
                                                (self.duplicate_text_of_key(
                                                    &index,
                                                    &record.origin_key,
                                                ))
                                                .into(),
                                                (self.qualified_key(index.read().name.original())).into(),
                                            ]),
                                    ),
                                ));
                            }
                            record.skip = true;
                        } else if tidb_tablecodec::index_kv_is_unique(&original) {
                            let in_value = tidb_tablecodec::decode_handle_in_index_value(&original)
                                .map_err(|error| KvTableError::Decode(format!("{error:?}")))?;
                            // Go `tmpRec.handle.Equal(hdInVal)`: a global
                            // index's handles match only in one partition.
                            if in_value.as_ref().is_some_and(|in_value| record.raw_handle.equal(in_value)) {
                                // The delete matches: drop it from the check.
                                seen.insert(record.origin_key.clone(), None);
                            } else if let Some(owner) = in_value {
                                // Several changes hit the key: delete only when
                                // the row the index names is gone. Go
                                // `EncodeRecordKey` reads a partition handle's
                                // row in its own partition.
                                let owner_physical_id = match &owner {
                                    tidb_kv::Handle::Partition(partition) => partition.partition_id(),
                                    _ => physical_id,
                                };
                                let row_key = self.record_key_of(owner_physical_id, &convert_handle(&owner));
                                let exists = match store.get(&Key::from_bytes(row_key)) {
                                    Ok(value) => !value.is_empty(),
                                    Err(tidb_kv::storage::StorageError::NotFound) => false,
                                    Err(error) => return Err(error.into()),
                                };
                                record.skip = exists;
                            }
                        }
                    }
                    None if record.distinct => {
                        seen.insert(record.origin_key.clone(), Some(record.value.clone()));
                    }
                    None => {}
                }
            }
        }
        let mut batch = ReorgBatch {
            next_key,
            done,
            scanned,
            ..ReorgBatch::default()
        };
        for record in records {
            if record.skip {
                continue;
            }
            let origin = Key::from_bytes(record.origin_key);
            if record.delete {
                store.delete(origin)?;
            } else {
                store.set(origin, record.value)?;
            }
            store.delete(Key::from_bytes(record.temp_key))?;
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

    fn duplicate_text_of_key(&self, index: &Index, key: &[u8]) -> String {
        tidb_tablecodec::cut_index_key(key, index.column_offsets.len())
            .ok()
            .map(|(values, _)| {
                values
                    .iter()
                    .map(|encoded| {
                        tidb_codec::decode_one(encoded)
                            .map(|(_, datum)| tidb_table::tables::datum_text(&datum))
                            .unwrap_or_default()
                    })
                    .collect::<Vec<_>>()
                    .join("-")
            })
            .unwrap_or_default()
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
        let decoder = reorg_row_decoder(self, decode_context)?;
        let types: std::collections::BTreeMap<i64, tidb_datatype::FieldType> = self
            .deletable_columns()
            .iter()
            .filter(|column| column.read().state != tidb_model::SchemaState::PUBLIC)
            .map(|column| (column.read().id, column.read().field_type.clone()))
            .collect();
        let mut rows = Vec::new();
        let mut task_done = false;
        {
            let mut iter = store.iter(
                Some(&Key::from_bytes(start.to_vec())),
                Some(&Key::from_bytes(end.to_vec())),
            )?;
            loop {
                if !iter.valid() {
                    task_done = true;
                    break;
                }
                if rows.len() >= batch_count {
                    break;
                }
                let key = iter.key().as_bytes().to_vec();
                if key.as_slice() >= end {
                    task_done = true;
                    break;
                }
                rows.push((key, iter.value().to_vec()));
                iter.next()?;
            }
            iter.close();
        }
        if rows.is_empty() {
            task_done = true;
        }
        let next_key = if task_done {
            end.to_vec()
        } else {
            key_next(&rows.last().expect("a full batch has rows").0)
        };
        let mut batch = ReorgBatch {
            next_key,
            done: task_done,
            ..ReorgBatch::default()
        };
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
/// Go `IndexRecordChunk.Chunk`: the rows one batch of a table scan task
/// read, with the batch's end key and decode warnings.
pub struct IngestRows {
    /// Go row count, end key and decode warnings.
    pub batch:ReorgBatch,
    /// The decoded rows: record key, handle and column values.
    pub rows:Vec<(Vec<u8>,TableHandle,Vec<tidb_datatype::Datum>)>,
}
impl IngestRows {
    /// Go `Chunk.NumRows`.
    #[must_use]
    pub fn num_rows(&self)->usize{self.rows.len()}
}
/// Go `tableScanWorker.scanRecords`' `fetchTableScanResult`: at most
/// `batch_count` rows of `[start, end)`, decoded with the same row decoder
/// as table writes. Callers hold one read snapshot per task.
pub fn fetch_ingest_rows(
    table:&mut TableCommon,
    store:&dyn tidb_kv::storage::TableStorage,
    start:&[u8],end:&[u8],batch_count:usize,
    decode_context:&RowDecodeContext,
)->Result<IngestRows,KvTableError>{
    let (rows,mut batch)=table.fetch_reorg_rows(store,start,end,batch_count,decode_context)?;
    batch.scanned=rows.len() as u64;
    Ok(IngestRows{batch,rows})
}
/// Go `writeChunk`: the index KVs of `rows` for each index of `index_ids`,
/// with the same index codecs as table writes. A partial index takes the rows
/// its condition holds for.
pub fn encode_index_kvs(
    table:&TableCommon,
    index_ids:&[i64],physical_id:i64,
    rows:&[(Vec<u8>,TableHandle,Vec<tidb_datatype::Datum>)],
    zone:&tidb_datatype::SessionTimeZone,
)->Result<Vec<IndexKV>,KvTableError>{
    let indexes=index_ids.iter().map(|id|table.indexes().iter().find(|i|i.read().id==*id).cloned().ok_or_else(||KvTableError::Decode(format!("index {id} is not on the table")))).collect::<Result<Vec<_>,_>>()?;
    let mut entries=Vec::new();
    for (_,handle,row) in rows {
        let row_id=match handle{TableHandle::Int(value)=>{let mut bytes=Vec::new();tidb_codec::encode_int(&mut bytes,*value);bytes},TableHandle::Common(bytes)=>bytes.clone()};
        for index in &indexes {
            if !table.index_condition_holds(index,row,zone)? {
                continue;
            }
            for entry in table.index_entries_for_write(index,row,handle,physical_id,zone)? {
                let value=table.gen_index_value(index,&entry.values,row,handle,entry.distinct,physical_id,zone)?;
                entries.push(IndexKV{index_id:index.read().id,key:entry.key,value,row_id:row_id.clone()});
            }
        }
    }
    Ok(entries)
}
