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

//! DML during a partition reorganization: the double write of Go's
//! `partitionedTable` (`pkg/table/tables/partition.go`,
//! `newPartitionedTable`'s reorg setup, `partitionedTableAddRecord`,
//! `RemoveRecord`, `partitionedTableUpdateRecord`, `locateReorgPartition`,
//! `dataEqRec`).
//!
//! While a DDL runs REORGANIZE PARTITION, REMOVE PARTITIONING or ALTER TABLE
//! ... PARTITION BY, every row written into a partition being reorganized is
//! written again into the partition the new scheme routes it to, so the
//! reorganization's copy stays complete. Each side keeps its own index set:
//! the side that is not yet (or no longer) public writes its indexes in a
//! non-public state, without assertions.

use std::collections::{BTreeMap, BTreeSet};

use tidb_datatype::Datum;
use tidb_kv::storage::TableStorage;
use tidb_kv::Key;

use super::table_meta::IndexState;
use super::{
    AddRecordOpt, Index, KvTableError, NonPublicIndex, RowDecodeContext, TableCommon, TableHandle, UpdateRecordOpt,
};
use crate::partition_routing::PartitionExpr;

/// One table's ongoing partition reorganization, as Go's
/// `partitionedTable` holds it.
#[derive(Clone, Debug)]
pub struct PartitionDoubleWrite {
    /// Go `reorgPartitionExpr` over the reorganization's other definition
    /// set: where a double write goes.
    pub spec: PartitionExpr,
    /// Go `reorganizePartitions`: writes to these partitions are written
    /// again through [`Self::spec`].
    pub reorganize: BTreeSet<i64>,
    /// Go `doubleWritePartitions`: the copies' partitions, which no read
    /// sees.
    pub double_write: BTreeSet<i64>,
    /// Go `DDLState == StateDeleteOnly || StatePublic`: only deletions are
    /// mirrored.
    pub delete_only: bool,
    /// Go's per-partition `tblInfo.Indices` (`DroppingDefinitionIndices` /
    /// `AddingDefinitionIndices`), by physical partition id.
    pub index_modes: BTreeMap<i64, PartitionIndexMode>,
}

/// How one partition's copy of the indexes differs from the table's.
#[derive(Clone, Debug, Default)]
pub struct PartitionIndexMode {
    /// The state Go's clone gives every untouched index here (`DDLState`
    /// for an adding partition before the change is public, `WriteOnly`
    /// for a dropping one after); `None` keeps them as they are.
    pub state: Option<tidb_model::SchemaState>,
    /// Indexes this partition does not carry (Go `DDLChangedIndex`: a new
    /// index only on adding partitions, a replaced one only on dropping
    /// ones).
    pub excluded: BTreeSet<i64>,
    /// `DDLChangedIndex` entries this partition carries as they are, in
    /// their own state rather than [`Self::state`].
    pub changed: BTreeSet<i64>,
}

impl TableCommon {
    /// Installs (or clears) the table's ongoing partition reorganization.
    pub fn set_partition_reorg(&mut self, reorg: Option<PartitionDoubleWrite>) {
        self.partition_reorg = reorg.map(Box::new);
    }

    /// The table's ongoing partition reorganization, if any.
    #[must_use]
    pub fn partition_reorg(&self) -> Option<&PartitionDoubleWrite> {
        self.partition_reorg.as_deref()
    }

    /// The indexes a write into `physical_id` maintains: the table's, or the
    /// partition's own set during a reorganization.
    pub(crate) fn partition_index_sets(
        &self,
        physical_id: i64,
    ) -> (std::borrow::Cow<'_, [Index]>, std::borrow::Cow<'_, [NonPublicIndex]>) {
        use std::borrow::Cow;
        // Go's write loops (`addIndices`, `rebuildUpdateRecordIndices`,
        // `removeRowIndices`) skip `IsColumnarIndex`: the columnar replica
        // builds it, no entry is filed under the table.
        if self.partition_reorg.is_none()
            && !self.indexes.iter().any(|index| index.read().is_columnar_index())
            && !self.nonpublic_indexes.iter().any(|index| index.index.read().is_columnar_index())
        {
            return (Cow::Borrowed(&self.indexes), Cow::Borrowed(&self.nonpublic_indexes));
        }
        let (indexes, nonpublic) = self.selected_index_sets(physical_id);
        (Cow::Owned(indexes), Cow::Owned(nonpublic))
    }

    /// [`Self::partition_index_sets`] when some index is left out.
    #[cold]
    #[inline(never)]
    fn selected_index_sets(&self, physical_id: i64) -> (Vec<Index>, Vec<NonPublicIndex>) {
        let indexes = self.indexes.iter().filter(|index| !index.read().is_columnar_index());
        let nonpublic = self
            .nonpublic_indexes
            .iter()
            .filter(|index| !index.index.read().is_columnar_index());
        let mode = self
            .partition_reorg
            .as_deref()
            .and_then(|reorg| reorg.index_modes.get(&physical_id));
        let Some(mode) = mode else {
            return (indexes.cloned().collect(), nonpublic.cloned().collect());
        };
        let mut normal = Vec::new();
        let mut stateful: Vec<NonPublicIndex> = nonpublic
            .filter(|index| !mode.excluded.contains(&index.index.read().id))
            .cloned()
            .collect();
        for index in indexes {
            if mode.excluded.contains(&index.read().id) {
                continue;
            }
            match mode.state {
                Some(state) if !index.clustered_primary && !mode.changed.contains(&index.read().id) => {
                    stateful.push(NonPublicIndex {
                        index: index.clone(),
                        state: IndexState {
                            state,
                            backfill: tidb_model::BackfillState::INAPPLICABLE,
                        },
                    });
                }
                _ => normal.push(index.clone()),
            }
        }
        (normal, stateful)
    }

    /// Go `locateReorgPartition`: the partition the reorganization's scheme
    /// routes `row` to.
    pub fn locate_reorg_partition(
        &self,
        row: &[Datum],
        ctx: &dyn tidb_exprctx::Columns,
    ) -> Result<Option<i64>, KvTableError> {
        let Some(reorg) = self.partition_reorg.as_deref() else {
            return Ok(None);
        };
        let pi = self
            .meta
            .read()
            .get_partition_info()
            .expect("a reorganizing table's TableInfo carries its PartitionInfo");
        let pi = pi.read();
        use tidb_model::{ActionType, SchemaState};
        let mut reorg_defs = &pi.adding_definitions;
        if matches!(
            pi.ddl_action,
            ActionType::ACTION_REORGANIZE_PARTITION
                | ActionType::ACTION_REMOVE_PARTITIONING
                | ActionType::ACTION_ALTER_TABLE_PARTITIONING
        ) && pi.ddl_state == SchemaState::PUBLIC
        {
            reorg_defs = &pi.dropping_definitions;
        }
        if pi.ddl_state == SchemaState::DELETE_REORGANIZATION {
            reorg_defs = &pi.dropping_definitions;
        }
        reorg_defs
            .with_visible(|reorg_defs| {
                let idx = reorg.spec.locate_partition_common(
                    reorg_defs.len() as u64,
                    row,
                    &self.public_columns,
                    ctx,
                )?;
                Ok(Some(reorg_defs[idx].id))
            })
            .map_err(super::routing_error)
    }

    /// Whether writes to `physical_id` are mirrored.
    fn reorganizes(&self, physical_id: i64) -> bool {
        self.partition_reorg
            .as_deref()
            .is_some_and(|reorg| reorg.reorganize.contains(&physical_id))
    }

    fn reorg_delete_only(&self) -> bool {
        self.partition_reorg
            .as_deref()
            .is_some_and(|reorg| reorg.delete_only)
    }

    /// Whether the table's rows are clustered by their primary key.
    pub fn clustered(&self) -> bool {
        self.pk_handle_offset.is_some() || !self.common_handle_offsets.is_empty()
    }

    /// Go `TableCommon.skipAssert`: the partition is one of the
    /// reorganization's copies, which is not public.
    pub(crate) fn skip_assert(&self, physical_id: i64) -> bool {
        self.partition_reorg
            .as_deref()
            .is_some_and(|reorg| reorg.double_write.contains(&physical_id))
    }

    /// The stored copy under `handle` in `physical_id`, if any.
    pub fn partition_copy(
        &self,
        store: &dyn TableStorage,
        physical_id: i64,
        handle: &TableHandle,
    ) -> Result<Option<Vec<u8>>, KvTableError> {
        let key = Key::from_bytes(super::encode_row_key_with_handle(
            physical_id,
            &handle.record_handle(),
        ));
        match store.get(&key) {
            Ok(value) if value.is_empty() => Ok(None),
            Ok(value) => Ok(Some(value)),
            Err(tidb_kv::storage::StorageError::NotFound) => Ok(None),
            Err(error) => Err(KvTableError::from(error)),
        }
    }

    /// Go `dataEqRec`: whether a stored copy holds exactly `row`'s values
    /// for every column it stores.
    fn copy_equals_row(
        &self,
        handle: &TableHandle,
        copy: &[u8],
        row: &[Datum],
        ctx: &dyn tidb_tblctx::MutateContext,
    ) -> Result<bool, KvTableError> {
        let stored = self.decode_row_entry(handle, copy, &RowDecodeContext::for_write(ctx))?;
        Ok(stored.iter().zip(row).all(|(left, right)| left == right))
    }

    /// Go `partitionedTableAddRecord`: the row's partition takes it, and
    /// during a reorganization the partition the new scheme routes it to.
    pub(crate) fn partitioned_table_add_record(
        &self,
        store: &dyn TableStorage,
        row: &[Datum],
        record_id: Option<i64>,
        opt: AddRecordOpt,
        ctx: &dyn tidb_exprctx::Columns,
        stats_ctx: Option<&dyn tidb_tblctx::MutateContext>,
    ) -> Result<TableHandle, KvTableError> {
        let pid = self.locate_partition(row, ctx)?;
        let handle = self.physical_add_record(store, pid, row, record_id, opt, ctx, stats_ctx)?;
        if self.reorg_delete_only() || !self.reorganizes(pid) {
            return Ok(handle);
        }
        // "Double write to the ongoing reorganized partition"
        if let Some(pid) = self.locate_reorg_partition(row, ctx)? {
            // "Preserve the _tidb_rowid also in the new partition!"
            self.physical_add_record(store, pid, row, self.row_id_of(&handle), opt, ctx, stats_ctx)?;
        }
        Ok(handle)
    }

    /// The `_tidb_rowid` a record of a heap table is stored under, `None`
    /// when the table is clustered.
    fn row_id_of(&self, handle: &TableHandle) -> Option<i64> {
        match handle {
            TableHandle::Int(row_id) if !self.clustered() => Some(*row_id),
            _ => None,
        }
    }

    /// Go `partitionedTable.RemoveRecord`: the row leaves its partition, and
    /// so does its reorganized copy -- a heap table's only while the copy
    /// still holds this row's values.
    pub(crate) fn partitioned_table_remove_record(
        &self,
        store: &dyn TableStorage,
        handle: &TableHandle,
        row: &[Datum],
        ctx: &dyn tidb_tblctx::MutateContext,
    ) -> Result<(), KvTableError> {
        let from = self.locate_partition(row, ctx)?;
        // Both records take the non-public values the partition holds.
        let write_row = self.delete_write_row(store, from, handle, row, ctx)?;
        let row = write_row.as_deref().unwrap_or(row);
        self.physical_remove_record(store, from, handle, row, ctx)?;
        if !self.reorganizes(from) {
            return Ok(());
        }
        let Some(new_from) = self.locate_reorg_partition(row, ctx)? else {
            return Ok(());
        };
        if !self.clustered() {
            match self.partition_copy(store, new_from, handle)? {
                Some(copy) if self.copy_equals_row(handle, &copy, row, ctx)? => {}
                _ => return Ok(()),
            }
        }
        self.physical_remove_record(store, new_from, handle, row, ctx)
    }

    /// Go `partitionedTableUpdateRecord`.
    pub(crate) fn partitioned_table_update_record(
        &self,
        store: &dyn TableStorage,
        handle: &TableHandle,
        curr_data: &[Datum],
        new_data: &[Datum],
        opt: UpdateRecordOpt,
        ctx: &dyn tidb_tblctx::MutateContext,
    ) -> Result<(), KvTableError> {
        let from = self.locate_partition(curr_data, ctx)?;
        let to = self.locate_partition(new_data, ctx)?;
        Self::with_staging(store, |_| {
            if from != to {
                // The row leaves its old partition, and the new one gives a
                // heap row a new `_tidb_rowid`.
                self.physical_remove_record(store, from, handle, curr_data, ctx)?;
                let new_handle =
                    self.physical_add_record(store, to, new_data, None, opt.get_add_record_opt(), ctx, Some(ctx))?;
                self.update_reorganized_copies(store, (from, to), handle, &new_handle, curr_data, new_data, opt, ctx)?;
                return Ok(());
            }
            if self.clustered() {
                self.physical_update_record(store, to, handle, curr_data, new_data, opt, ctx)?;
                self.update_reorganized_copies(store, (from, to), handle, handle, curr_data, new_data, opt, ctx)?;
                return Ok(());
            }
            // "We don't yet know if there will be a new record id generate or
            // not, better defer handling current record until checked
            // reorganized partitions so we know!"
            let moved =
                self.update_reorganized_copies(store, (from, to), handle, handle, curr_data, new_data, opt, ctx)?;
            let Some(row_id) = moved else {
                return self.physical_update_record(store, to, handle, curr_data, new_data, opt, ctx);
            };
            self.physical_remove_record(store, from, handle, curr_data, ctx)?;
            let opt = opt.get_add_record_opt_keep_record_id();
            self.physical_add_record(store, to, new_data, Some(row_id), opt, ctx, Some(ctx))?;
            Ok(())
        })
    }

    /// `partitionedTableUpdateRecord`'s second half: the copies of the old
    /// and the new row in the partitions the reorganization's scheme routes
    /// them to. Returns the new `_tidb_rowid` of a heap row whose own is taken
    /// by another row there.
    #[allow(clippy::too_many_arguments)]
    fn update_reorganized_copies(
        &self,
        store: &dyn TableStorage,
        (from, to): (i64, i64),
        handle: &TableHandle,
        new_handle: &TableHandle,
        curr_data: &[Datum],
        new_data: &[Datum],
        opt: UpdateRecordOpt,
        ctx: &dyn tidb_tblctx::MutateContext,
    ) -> Result<Option<i64>, KvTableError> {
        let new_to = if self.reorganizes(to) { self.locate_reorg_partition(new_data, ctx)? } else { None };
        let new_from = if self.reorganizes(from) { self.locate_reorg_partition(curr_data, ctx)? } else { None };
        let new_to = new_to.filter(|_| !self.reorg_delete_only());
        // "Always do Remove+Add, to always have the indexes in-sync, since the
        // indexes might not been created yet, i.e. not backfilled yet."
        if self.clustered() {
            if let Some(new_from) = new_from {
                self.physical_remove_record(store, new_from, handle, curr_data, ctx)?;
            }
            if let Some(new_to) = new_to {
                self.physical_add_record(store, new_to, new_data, None, opt.get_add_record_opt(), ctx, Some(ctx))?;
            }
            return Ok(None);
        }
        // A copy may belong to another row with the same `_tidb_rowid`, after
        // an EXCHANGE PARTITION.
        let is_this_row = |copy: Option<Vec<u8>>| {
            copy.map(|copy| self.copy_equals_row(handle, &copy, curr_data, ctx)).transpose()
        };
        let mut same = None;
        if let Some(new_from) = new_from {
            let from_is_same = is_this_row(self.partition_copy(store, new_from, handle)?)?;
            if from_is_same == Some(true) {
                self.physical_remove_record(store, new_from, handle, curr_data, ctx)?;
            }
            if new_to == Some(new_from) {
                same = from_is_same;
            }
        }
        let Some(new_to) = new_to else {
            return Ok(None);
        };
        // A row with a new `_tidb_rowid` cannot be found there.
        if Some(new_to) != new_from && new_handle == handle {
            same = is_this_row(self.partition_copy(store, new_to, handle)?)?;
        }
        let new_handle = if same == Some(false) {
            &self.handle_of_row(new_data, &ctx.session_zone(), 0, Some(ctx))?
        } else {
            new_handle
        };
        let row_id = self.row_id_of(new_handle);
        let opt = opt.get_add_record_opt_keep_record_id();
        self.physical_add_record(store, new_to, new_data, row_id, opt, ctx, Some(ctx))?;
        Ok(row_id.filter(|_| new_handle != handle))
    }
}
