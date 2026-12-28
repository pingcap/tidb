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

//! Go `pkg/executor/delete.go`: `DeleteExec`, which removes the rows of one
//! table or of a join. The read, which carries the columns removing a row
//! needs, and where each written table's columns sit in one of its rows
//! (`TblColPosInfos`) are the planner's (`buildDelete`).
//!
//! * A single-table DELETE removes each chunk's rows before it asks its
//!   source for the next chunk, and may commit in batches.
//! * A joined DELETE reads the whole join first (`tblRowMap`), so a row
//!   several join paths reach, or that two aliases name, is removed once.
//! * Under IGNORE a row a foreign key refuses to let go is skipped with a
//!   warning. `QUICK` and `RETURNING` are parsed and ignored, as in Go.

use std::sync::Arc;

use tidb_datatype::Datum;
use tidb_driver_error::DriverError;
use tidb_infoschema::SessionExtendedInfoSchema;
use tidb_planner_core_operator_physicalop::physical_common_plans::WrittenTable;
use tidb_planner_core_operator_physicalop::PhysicalDmlRoot;
use tidb_table::tables::{TableCommon, TableHandle};

use crate::driver::batch_dml::{source_context, BatchDml};
use crate::driver::dml::delete_record::DeleteRecords;
use crate::driver::dml::{kv_write_error, MLogTables};
use crate::update::{build_handle, written_table};

/// Go `DeleteExec`.
struct DeleteExec<'a> {
    ctx: &'a crate::StmtContext,
    dml: &'a crate::adapter::exec_stmt::DmlExec,
    source: &'a tidb_planner_core_operator_physicalop::PhysicalPlan,
    zone: tidb_datatype::SessionTimeZone,
    ignore_err: bool,
    /// Go `tblColPosInfos` and `tblID2Table`.
    targets: Vec<(&'a WrittenTable, Arc<TableCommon>)>,
    records: DeleteRecords<'a>,
}

/// Go `executorBuilder.buildDelete` and `DeleteExec.Next`: removes the rows
/// `root`'s read delivers.
pub(crate) fn execute(
    delete: &tidb_ast::DeleteStmt,
    root: &PhysicalDmlRoot,
    catalog: &mut SessionExtendedInfoSchema,
    ctx: &crate::StmtContext,
    dml: &crate::adapter::exec_stmt::DmlExec,
    batch: Option<&mut BatchDml<'_>>,
) -> Result<crate::foreign_key::WithForeignKeyTrigger, DriverError> {
    let written = &*root.tbl_col_pos_infos;
    if written.is_empty() {
        return Err(DriverError::unsupported("a DELETE plan names no table to write"));
    }
    let fk = std::cell::RefCell::new(crate::foreign_key::WithForeignKeyTrigger::build(&root.fk_triggers, catalog)?);
    fk.borrow().prepare_fk_cascade_context(ctx);
    // Go `buildDelete`'s `wrapTableWithMLogIfExists`, per written table.
    let mlogs = MLogTables::wrap(
        catalog,
        written.iter().map(|written| (written.database.as_str(), written.table.as_str())),
        tidb_table::tables::mview_log::MLogSourceStmt::Delete,
    )?;
    let mut targets = Vec::with_capacity(written.len());
    for written in written {
        targets.push((written, Arc::clone(written_table(written, catalog)?)));
    }
    let mut exec = DeleteExec {
        ctx,
        dml,
        source: root
            .select_plan
            .as_ref()
            .ok_or_else(|| DriverError::unsupported("DELETE has no retained physical child"))?,
        zone: ctx.session_zone(),
        ignore_err: delete.ignore,
        targets,
        records: DeleteRecords::new(&fk).with_mlogs(&mlogs),
    };
    if matches!(delete.kind, tidb_ast::DeleteKind::Multi { .. }) {
        exec.delete_multi_tables_by_chunk(catalog)?;
    } else {
        exec.delete_single_table_by_chunk(catalog, batch)?;
    }
    drop(exec);
    Ok(fk.into_inner())
}

impl DeleteExec<'_> {
    /// Go `DeleteExec.deleteSingleTableByChunk`.
    fn delete_single_table_by_chunk(
        &mut self,
        catalog: &mut SessionExtendedInfoSchema,
        mut batch: Option<&mut BatchDml<'_>>,
    ) -> Result<(), DriverError> {
        let Self { ctx, dml, source, zone, ignore_err, targets, records } = self;
        let (written, table) = &targets[0];
        let width = table.columns().len();
        let schema_columns = source.schema().map_or(0, |schema| schema.columns.len());
        // Go's `recordWriteCPUWork` of each chunk's rows, summed: the work is
        // linear in them.
        let mut processed_rows = 0;
        let batch_size = batch.as_deref().and_then(BatchDml::delete_size);
        let source_ctx = source_context(batch.as_deref(), ctx);
        let mut row_count = 0;
        crate::adapter::exec_stmt::execute_dml_source_writing(
            source,
            catalog,
            source_ctx.as_ref().unwrap_or(ctx),
            dml,
            |catalog, mut row, _| {
                if schema_columns != row.len() {
                    let count = |key: &str, count: usize| {
                        tidb_log::Field::new(key, tidb_log::Value::I64(i64::try_from(count).unwrap_or(i64::MAX)))
                    };
                    tidb_logutil::bg_logger().error(
                        "schema columns and fields mismatch",
                        &[count("len(columns)", schema_columns), count("len(fields)", row.len())],
                    );
                    return Err(DriverError::unsupported("schema columns and fields mismatch"));
                }
                if let (Some(batch), Some(size)) = (batch.as_deref_mut(), batch_size) {
                    if row_count >= size {
                        batch.do_batch_delete(ctx, &written.database)?;
                        row_count = 0;
                    }
                }
                processed_rows += 1;
                // Go `deleteOneRow`.
                let handle = TableHandle::from(&build_handle(written, zone, &row)?);
                let stored = written.col_pos.stored_row(&mut row, width);
                if remove_row(records, catalog, written, &handle, &stored, *ignore_err, ctx)? {
                    row_count += 1;
                }
                Ok(())
            },
        )?;
        dml.record_write_cpu_work(&table.read_meta(), processed_rows);
        Ok(())
    }

    /// Go `DeleteExec.deleteMultiTablesByChunk`: every row to remove is
    /// collected before the first one is.
    #[inline(never)] // seldom run: kept out of its hot caller
    fn delete_multi_tables_by_chunk(&mut self, catalog: &mut SessionExtendedInfoSchema) -> Result<(), DriverError> {
        // Go `tblRowMap`, keyed by table: the rows of the target that names
        // the table first.
        let mut tbl_row_map: Vec<tidb_kv::MemAwareHandleMap<HandleInfoPair>> = Vec::new();
        tbl_row_map.resize_with(self.targets.len(), tidb_kv::MemAwareHandleMap::new);
        let dml = self.dml;
        dml.next(|| {
            crate::adapter::exec_stmt::execute_dml_source(self.source, catalog, self.ctx, Some(dml), true, |row| {
                self.compose_tbl_row_map(&mut tbl_row_map, row)
            })
        })?;
        dml.next(|| self.remove_rows_in_tbl_row_map(catalog, &tbl_row_map))
    }

    /// Go `DeleteExec.composeTblRowMap`.
    fn compose_tbl_row_map(
        &self,
        tbl_row_map: &mut [tidb_kv::MemAwareHandleMap<HandleInfoPair>],
        mut joined_row: Vec<Datum>,
    ) -> Result<(), DriverError> {
        let joined_row_mem = tidb_datatype::estimated_mem_usage(&joined_row, 1);
        let mut total_mem_delta = 0;
        for (written, table) in &self.targets {
            let col_pos = &written.col_pos;
            if col_pos.unmatched_outer_row(&joined_row) {
                continue;
            }
            let mut handle = build_handle(written, &self.zone, &joined_row)?;
            let handle_val = col_pos.stored_row(&mut joined_row, table.columns().len()).into_owned();
            // "After EXCHANGE PARTITION, _tidb_rowid is only unique within a
            // partition."
            if table.partition().is_some() && !table.read_meta().has_clustered_index() {
                let physical_id = table.locate_partition(&handle_val, self.ctx).map_err(kv_write_error)?;
                handle = tidb_kv::PartitionHandle::new(physical_id, Some(handle)).into();
            }
            let first = self
                .targets
                .iter()
                .position(|(first, _)| first.col_pos.tbl_id == col_pos.tbl_id)
                .expect("a target names its own table");
            let rows = &mut tbl_row_map[first];
            if rows.get(&handle).is_none() {
                total_mem_delta += joined_row_mem + i64::try_from(handle.extra_mem_size()).unwrap_or(i64::MAX);
            }
            total_mem_delta += rows.set(handle, HandleInfoPair { handle_val });
        }
        self.dml.mem_tracker.consume_checked(total_mem_delta).map_err(DriverError::from)
    }

    /// Go `DeleteExec.removeRowsInTblRowMap`. Go ranges its maps in no
    /// defined order; these go by target, then handle.
    fn remove_rows_in_tbl_row_map(
        &mut self,
        catalog: &mut SessionExtendedInfoSchema,
        tbl_row_map: &[tidb_kv::MemAwareHandleMap<HandleInfoPair>],
    ) -> Result<(), DriverError> {
        for ((written, table), rows) in self.targets.iter().zip(tbl_row_map) {
            let mut doomed = Vec::new();
            rows.range(|handle, pair| {
                doomed.push((TableHandle::from(handle), pair.handle_val.clone()));
                true
            });
            doomed.sort_by(|left, right| left.0.cmp(&right.0));
            let mut processed_rows = 0;
            let removed = doomed.iter().try_for_each(|(handle, row)| {
                processed_rows += 1;
                remove_row(&mut self.records, catalog, written, handle, row, self.ignore_err, self.ctx).map(|_| ())
            });
            self.dml.record_write_cpu_work(&table.read_meta(), processed_rows);
            removed?;
        }
        Ok(())
    }
}

/// Go `DeleteExec.removeRow`; answers whether the row was removed, and not
/// kept by a foreign key under IGNORE.
fn remove_row(
    records: &mut DeleteRecords<'_>,
    catalog: &mut SessionExtendedInfoSchema,
    written: &WrittenTable,
    handle: &TableHandle,
    row: &[Datum],
    ignore_err: bool,
    ctx: &crate::StmtContext,
) -> Result<bool, DriverError> {
    let removed = records.write(catalog, &written.database, &written.table, handle, row, ignore_err, ctx)?;
    if removed {
        ctx.add_affected_rows(1);
    }
    Ok(removed)
}

/// Go `handleInfoPair`: a `tblRowMap` row, its table's columns of the joined
/// row.
struct HandleInfoPair {
    handle_val: Vec<Datum>,
}

impl tidb_hack::MapValueLayout for HandleInfoPair {
    // Go `struct{ handleVal []types.Datum; posInfo *TblColPosInfo }`.
    const SOURCE_SIZE: usize = 32;
    const SOURCE_ALIGN: usize = 8;
}
