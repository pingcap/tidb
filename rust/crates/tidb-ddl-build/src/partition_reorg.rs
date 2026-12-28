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

//! Go `pkg/ddl/partition.go`'s row work over a partitioned table:
//! `reorgPartitionWorker.BackfillData` copies a batch of a reorganized
//! partition's rows to the partitions the new scheme routes them to, and
//! `checkExchangePartitionRecordValidation` tests a row of the table being
//! exchanged in against the partition's condition.

use tidb_table::tables::{TableCommon, KvTableError, RowDecodeContext, TableHandle};
use tidb_kv::Key;

use crate::backfilling::ReorgBatch;

/// The partition reorganization's row work over a [`TableCommon`].
pub trait KvTablePartitionReorg {
    /// Go `reorgPartitionWorker.BackfillData` for one batch of the
    /// reorganized partition `physical_id`'s rows in `[start, end)`: each
    /// stored record is copied, byte for byte, to the partition the new
    /// scheme routes it to, under the same handle. A heap table's copy that
    /// is already there with the same bytes (double written by DML since)
    /// is skipped; one holding another row (two partitions shared a
    /// `_tidb_rowid` after an EXCHANGE PARTITION) moves the source row to a
    /// fresh handle first, in its own partition, so the double writes keep
    /// finding it. Every source record not rewritten is locked.
    fn reorg_partition_batch(
        &mut self,
        store: &dyn tidb_kv::storage::TableStorage,
        physical_id: i64,
        start: &[u8],
        end: &[u8],
        batch_count: usize,
        ctx: &dyn tidb_tblctx::MutateContext,
    ) -> Result<ReorgBatch, KvTableError>;

}

impl KvTablePartitionReorg for TableCommon {
    fn reorg_partition_batch(
        &mut self,
        store: &dyn tidb_kv::storage::TableStorage,
        physical_id: i64,
        start: &[u8],
        end: &[u8],
        batch_count: usize,
        ctx: &dyn tidb_tblctx::MutateContext,
    ) -> Result<ReorgBatch, KvTableError> {
        let decode_context = RowDecodeContext::for_write(ctx);
        let decoder = self.row_decoder(None, &decode_context)?;
        // Go `fetchRowColVals`: the records with their raw values, and the key
        // each has in the new partition.
        let (records, mut batch) = crate::backfilling::iterate_snapshot_keys(
            store,
            start,
            end,
            batch_count,
            "iterateSnapshotKeys in reorgPartitionWorker fetchRowColVals",
            |key, value| {
                let (handle, row) = decoder.decode_record(key, value)?;
                let target = self
                    .locate_reorg_partition(&row, ctx)?
                    .ok_or_else(|| KvTableError::Decode("the table is not being reorganized".to_owned()))?;
                Ok((handle, row, value.to_vec(), target))
            },
        )?;
        let zone = ctx.session_zone();
        let new_key = |target: i64, handle: &TableHandle| {
            Key::from_bytes(tidb_tablecodec::table_key::encode_row_key_with_handle(target, &handle.record_handle()))
        };
        // A heap table's records may be in the new partition already: double
        // written, or another row under the same `_tidb_rowid` after an
        // EXCHANGE PARTITION.
        let found = if self.clustered() {
            std::collections::HashMap::new()
        } else {
            let new_keys: Vec<Key> = records.iter().map(|(_, (handle, _, _, target))| new_key(*target, handle)).collect();
            store.batch_get(&new_keys)?
        };
        for (source_key, (mut handle, row, value, target)) in records {
            batch.scanned += 1;
            let mut key = new_key(target, &handle);
            match found.get(&key) {
                // Already copied, or double written by DML.
                Some(copy) if *copy == value => {
                    batch.locks.push(source_key);
                    continue;
                }
                Some(_) => {
                    // Go `RemoveRecord` + `AddRecord` in the source
                    // partition, which gives the row a fresh handle.
                    self.remove_record(store, physical_id, &row, &handle, &zone, ctx.connection_id())?;
                    handle = self.handle_of_row(&row, &zone, 0, Some(ctx))?;
                    self.add_partition_copy(
                        store,
                        physical_id,
                        &row,
                        &handle,
                        &zone,
                        ctx.connection_id(),
                        false,
                        false,
                        false,
                        ctx.row_encoding_config(),
                    )?;
                    key = new_key(target, &handle);
                }
                None => batch.locks.push(source_key),
            }
            // The copy's indexes are built by the next phase, or by any DML
            // that touches the row.
            store.set(key, value).map_err(KvTableError::from)?;
            batch.added += 1;
        }
        Ok(batch)
    }

}
