// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use tidb_chunk::chunk::Chunk;
use tidb_datatype::FieldType;

use super::{DriverError, SelectMeta};
use crate::{Executor, StatementMemory};

/// A result's column names and types, shared: a kept point get's plan
/// reuses them across executions, and a detached result shares them.
pub type ResultColumns = std::sync::Arc<[(String, FieldType)]>;

/// Go `recordSet`: an opened query executor whose results remain in chunks.
/// The caller retains the statement and snapshot until `finish`.
pub struct RecordSet {
    executor: Option<Box<dyn Executor>>,
    columns: ResultColumns,
    /// Go `ExecStmt.OutputNames`, one per column; empty when the plan has
    /// none.
    output_names: tidb_datatype::OutputNames,
    /// Go `SessionVars.CurrentDB` when the statement opened, shared with the
    /// session; `None` with no database selected.
    current_db: Option<std::sync::Arc<str>>,
    memory: StatementMemory,
    init_cap: usize,
    max_chunk_size: usize,
    /// Go `e.FoundRows()` of the root executor, read at the successful EOF.
    found_rows: Option<u64>,
    /// The executor tree once closed, freed with the record set: Go's
    /// closed executors are freed by its collector after the response, not
    /// before the statement's EOF is written.
    closed: Option<Box<dyn Executor>>,
    /// Go `PlanCacheStmt.PointGet.ColumnInfos`' slot when the record set
    /// runs a cached prepared plan: the connection keeps the result's
    /// column descriptions there for the plan's next execution.
    column_infos: Option<std::sync::Arc<tidb_planner_core_operator_physicalop::ExecMemo>>,
    /// Go `PsStmt.PointGet.Executor`'s slot when the executor may be kept
    /// for the cached plan's next execution: a tree that closed cleanly
    /// after reads without error returns there when the record set drops.
    point_get_memo: Option<std::sync::Arc<super::physical_builder::PointGetMemo>>,
    /// Go `ExecStmt.phaseOpenDurations[0]` and `phaseNextDurations[0]`.
    phase_durations: (std::time::Duration, std::time::Duration),
}

impl RecordSet {
    pub(super) fn open(
        mut executor: Box<dyn Executor>,
        columns: ResultColumns,
        memory: StatementMemory,
    ) -> Result<Self, DriverError> {
        let start = std::time::Instant::now();
        if let Err(error) = executor.open() {
            // Go ExecStmt.Exec closes even a partially opened tree and
            // preserves the Open error if cleanup fails too.
            let _ = executor.close();
            return Err(error.into());
        }
        Ok(Self {
            init_cap: executor.init_cap(),
            max_chunk_size: executor.max_chunk_size(),
            executor: Some(executor),
            columns,
            output_names: tidb_datatype::OutputNames::default(),
            current_db: None,
            memory,
            found_rows: None,
            closed: None,
            column_infos: None,
            point_get_memo: None,
            phase_durations: (start.elapsed(), std::time::Duration::ZERO),
        })
    }

    /// The time spent opening and reading the executor since the last call.
    pub(crate) fn take_phase_durations(&mut self) -> (std::time::Duration, std::time::Duration) {
        std::mem::take(&mut self.phase_durations)
    }

    /// Attaches the cached plan's column-description slot.
    #[must_use]
    pub fn with_column_infos(
        mut self,
        column_infos: Option<std::sync::Arc<tidb_planner_core_operator_physicalop::ExecMemo>>,
    ) -> Self {
        self.column_infos = column_infos;
        self
    }

    /// The slot a cleanly closed point-get tree returns to.
    #[must_use]
    pub(super) fn with_point_get_memo(mut self, memo: Option<std::sync::Arc<super::physical_builder::PointGetMemo>>) -> Self {
        self.point_get_memo = memo;
        self
    }

    /// The cached plan's column-description slot, when it runs one.
    pub fn column_infos(&self) -> Option<&std::sync::Arc<tidb_planner_core_operator_physicalop::ExecMemo>> {
        self.column_infos.as_ref()
    }

    /// Go `recordSet.TryDetach`: when `Detach(a.executor)` succeeds, the
    /// executor moves into a `staticrecordset.New(a.Fields(), e, ...)` and
    /// this record set keeps only its metadata. `None` leaves this record set
    /// as it was.
    pub fn try_detach(&mut self) -> Option<crate::staticrecordset::StaticRecordSet> {
        // Go `Detach(a.executor)`.
        if !self.executor.as_mut()?.detach() {
            return None;
        }
        let executor = self.executor.take()?;
        Some(crate::staticrecordset::StaticRecordSet::new(
            self.columns.clone(),
            self.output_names.clone(),
            self.current_db().to_owned(),
            executor,
            self.memory.clone(),
        ))
    }

    /// Attaches the plan's output names and the current database, from
    /// which `colNames2ResultFields` derives Go `recordSet.Fields()`.
    #[must_use]
    pub(super) fn with_output_names(
        mut self,
        output_names: tidb_datatype::OutputNames,
        current_db: Option<std::sync::Arc<str>>,
    ) -> Self {
        if output_names.len() == self.columns.len() {
            self.output_names = output_names;
            self.current_db = current_db;
        }
        self
    }

    /// Result field names and types, including after `finish`.
    pub fn columns(&self) -> &[(String, FieldType)] {
        &self.columns
    }

    /// Go `ExecStmt.OutputNames`, one per column; empty when the plan has
    /// none.
    pub fn output_names(&self) -> &tidb_datatype::OutputNames {
        &self.output_names
    }

    /// Go `SessionVars.CurrentDB` as the statement saw it.
    pub fn current_db(&self) -> &str {
        self.current_db.as_deref().unwrap_or_default()
    }

    /// Go `recordSet.NewChunk(alloc)` with an allocator: `alloc.Alloc` over
    /// the root executor's field types, initial capacity and max chunk size;
    /// without one, [`Self::new_chunk`].
    pub fn new_chunk_with_alloc(
        &self,
        alloc: Option<&std::sync::Arc<dyn tidb_chunk::alloc::Allocator>>,
    ) -> Chunk {
        let Some(alloc) = alloc else {
            return self.new_chunk();
        };
        match &self.executor {
            Some(executor) => alloc
                .alloc(executor.ret_field_types(), executor.init_cap(), executor.max_chunk_size())
                .into_pooled_chunk(),
            None => {
                let types: Vec<_> = self.columns.iter().map(|(_, ty)| ty.clone()).collect();
                alloc.alloc(&types, self.init_cap, self.max_chunk_size).into_pooled_chunk()
            }
        }
    }

    /// Go `recordSet.NewChunk(nil)` (how a session drains its own result,
    /// `sqlexec.DrainRecordSet`): `exec.NewFirstChunk`, outside the session's
    /// allocator, retaining schema after the executor closes.
    pub fn new_chunk(&self) -> Chunk {
        if let Some(executor) = &self.executor {
            return tidb_executor_internal_exec::new_first_chunk(executor.as_ref());
        }
        let types: Vec<_> = self.columns.iter().map(|(_, ty)| ty.clone()).collect();
        Chunk::new(&types, self.init_cap, self.max_chunk_size)
    }

    /// Fills a caller-owned chunk; an empty chunk is EOF, not implicit close.
    pub fn next(&mut self, req: &mut Chunk) -> Result<(), DriverError> {
        let result = self.next_inner(req);
        if result.is_err() {
            // A tree that failed is not kept for the next execution.
            self.point_get_memo = None;
        }
        result
    }

    fn next_inner(&mut self, req: &mut Chunk) -> Result<(), DriverError> {
        self.memory.check()?;
        let executor = self.executor.as_mut().ok_or_else(|| {
            DriverError::Mysql(crate::MysqlError::from_terror(
                &tidb_exeerrors::ERR_QUERY_INTERRUPTED
                    .gen_with_stack_by_args(&[]),
            ))
        })?;
        let start = std::time::Instant::now();
        let result = executor.next(req);
        self.phase_durations.1 += start.elapsed();
        result?;
        self.memory.check()?;
        if req.num_rows() == 0 {
            self.found_rows = executor.found_rows();
        }
        Ok(())
    }

    /// Go `recordSet.Next`'s `e.FoundRows()` after a successful EOF: the
    /// root executor's completed query total, or `None` to count the
    /// returned rows.
    #[must_use]
    pub const fn found_rows(&self) -> Option<u64> {
        self.found_rows
    }

    /// Releases the executor once, including when its Close reports an error.
    pub fn finish(&mut self) -> Result<(), DriverError> {
        if let Some(mut executor) = self.executor.take() {
            let closed = executor.close();
            if closed.is_err() {
                self.point_get_memo = None;
            }
            self.closed = Some(executor);
            closed?;
        }
        Ok(())
    }

    /// Materializes for consumers that explicitly require owned values,
    /// using the same chunk-producing execution as streaming consumers.
    pub fn collect(mut self) -> Result<SelectMeta, DriverError> {
        let types: Vec<_> = self.columns.iter().map(|(_, ty)| ty.clone()).collect();
        let mut req = self.new_chunk();
        let mut rows = Vec::new();
        loop {
            self.next(&mut req)?;
            if req.num_rows() == 0 {
                break;
            }
            for index in 0..req.num_rows() {
                rows.push(req.get_row(index).get_datum_row(&types));
            }
        }
        self.finish()?;
        Ok((self.columns.to_vec(), rows))
    }
}

impl Drop for RecordSet {
    fn drop(&mut self) {
        let _ = self.finish();
        if let (Some(memo), Some(mut executor)) = (self.point_get_memo.take(), self.closed.take()) {
            if executor.kept_for_reuse() {
                memo.keep_executor(executor);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn opened_record_set() -> RecordSet {
        let ctx = crate::StmtContext::for_query();
        let statement = ctx.parse("SELECT 1").unwrap();
        let tidb_ast::Stmt::Query(query) = &statement else {
            unreachable!()
        };
        super::super::open_query_meta_stmt_with_physical(
            query,
            None,
            &super::super::SessionExtendedInfoSchema::mock(),
            "test",
            &ctx,
        )
        .unwrap()
    }

    // Go pkg/executor/adapter_internal_test.go::TestRecordSetNewChunkAfterFinish.
    #[test]
    fn test_record_set_new_chunk_after_finish() {
        let mut rs = opened_record_set();
        rs.finish().unwrap();
        assert_eq!(rs.new_chunk().num_cols(), 1);
        assert_eq!(rs.columns().len(), 1);
    }

    /// The closed executor tree is freed with the record set, after the
    /// response is written, not inside `finish` before the EOF.
    #[test]
    fn a_finished_executor_is_freed_with_the_record_set() {
        use std::sync::atomic::{AtomicBool, Ordering};
        use std::sync::Arc;
        struct DropFlag(Box<dyn Executor>, Arc<AtomicBool>);
        impl Drop for DropFlag {
            fn drop(&mut self) {
                self.1.store(true, Ordering::SeqCst);
            }
        }
        impl Executor for DropFlag {
            fn open(&mut self) -> Result<(), crate::ExecError> { self.0.open() }
            fn next(&mut self, req: &mut Chunk) -> Result<(), crate::ExecError> { self.0.next(req) }
            fn close(&mut self) -> Result<(), crate::ExecError> { self.0.close() }
            fn schema(&self) -> &tidb_expr::schema::Schema { self.0.schema() }
            fn ret_field_types(&self) -> &[FieldType] { self.0.ret_field_types() }
            fn init_cap(&self) -> usize { self.0.init_cap() }
            fn max_chunk_size(&self) -> usize { self.0.max_chunk_size() }
            fn new_chunk(&self) -> Chunk { self.0.new_chunk() }
        }
        let mut rs = opened_record_set();
        let dropped = Arc::new(AtomicBool::new(false));
        let inner = rs.executor.take().unwrap();
        rs.executor = Some(Box::new(DropFlag(inner, Arc::clone(&dropped))));
        rs.finish().unwrap();
        assert!(!dropped.load(Ordering::SeqCst), "freed before the response");
        drop(rs);
        assert!(dropped.load(Ordering::SeqCst));
    }

    // Go pkg/executor/adapter_internal_test.go::TestRecordSetNextAfterFinish.
    #[test]
    fn test_record_set_next_after_finish() {
        let mut rs = opened_record_set();
        rs.finish().unwrap();
        let mut req = rs.new_chunk();
        let error = rs.next(&mut req).unwrap_err().to_mysql_error();
        assert_eq!(error.code, tidb_mysql::errors::errcode::ErrQueryInterrupted);
    }
}
