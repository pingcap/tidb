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

//! Go `CTEExec`, `cteProducer`, and `CTETableReaderExec`.
//!
//! A statement owns one producer per physical CTE storage ID. Every CTE
//! reader shares that producer and its complete result table; the recursive
//! plan reads the producer's current delta through a shared CTE-table reader.

use std::sync::Arc;
use tidb_goruntime::sync::Mutex;

use tidb_chunk::chunk::Chunk;
use tidb_chunk::row::Row;
use tidb_datatype::{Datum, FieldType};
use tidb_expr::schema::Schema;

use tidb_chunk::list::RowPtr;
use tidb_cteutil::CteStorage;
use tidb_executor_join::hash_table_v1::{hash_key_error, ConcurrentMapHashTable, HashContext};
use tidb_executor_internal_exec::{Executor, ExecutorMeta};
use tidb_driver_error::ExecError;
use crate::StmtContext;

pub(crate) type SharedCteStorage = Arc<Mutex<CteStorage>>;
pub(crate) type SharedCteProducer = Arc<Mutex<CteProducer>>;

/// Go `CTETableReaderExec`: scan the current recursive delta, restarting from
/// chunk zero whenever the producer advances the iteration marker.
pub(crate) struct CteTableReaderExec {
    meta: ExecutorMeta,
    iter_in: SharedCteStorage,
    chunk_index: usize,
    current_iteration: usize,
}

impl CteTableReaderExec {
    pub(crate) fn new(meta: ExecutorMeta, iter_in: SharedCteStorage) -> Self {
        Self {
            meta,
            iter_in,
            chunk_index: 0,
            current_iteration: 0,
        }
    }

    fn reset(&mut self) {
        self.chunk_index = 0;
        self.current_iteration = 0;
    }
}

/// Go `setFirstErr`: every error is logged, the first is the caller's.
fn set_first_err(first_error: &mut Result<(), ExecError>, new_error: Result<(), ExecError>, message: &str) {
    if let Err(error) = &new_error {
        tidb_logutil::bg_logger().error(
            "cte got error",
            &[
                tidb_log::Field::new("err", tidb_log::Value::Str(error.error_string())),
                tidb_log::Field::string("extra msg", message),
            ],
        );
        if first_error.is_ok() {
            *first_error = new_error;
        }
    }
}

impl Executor for CteTableReaderExec {
    fn open(&mut self) -> Result<(), ExecError> {
        self.reset();
        Ok(())
    }

    fn next(&mut self, req: &mut Chunk) -> Result<(), ExecError> {
        req.reset();
        let iteration = self.iter_in.lock().unwrap().iter();
        if self.current_iteration != iteration {
            if self.current_iteration > iteration {
                return Err(ExecError::internal(format!(
                    "invalid iteration for CTETableReaderExec (current: {}, storage: {})",
                    self.current_iteration, iteration
                )));
            }
            self.chunk_index = 0;
            self.current_iteration = iteration;
        }
        let chunk = {
            let storage = self.iter_in.lock().unwrap();
            if self.chunk_index >= storage.num_chunks() {
                return Ok(());
            }
            let chunk = storage.get_chunk(self.chunk_index)?.copy_construct_sel();
            chunk
        };
        *req = chunk;
        self.chunk_index += 1;
        Ok(())
    }

    fn close(&mut self) -> Result<(), ExecError> {
        self.reset();
        Ok(())
    }

    fn schema(&self) -> &Schema {
        self.meta.schema()
    }

    fn ret_field_types(&self) -> &[FieldType] {
        self.meta.ret_field_types()
    }

    fn init_cap(&self) -> usize {
        self.meta.init_cap()
    }

    fn max_chunk_size(&self) -> usize {
        self.meta.max_chunk_size()
    }

    fn new_chunk(&self) -> Chunk {
        self.meta.new_chunk()
    }
}

/// Shared Go `cteProducer` state. This is deliberately separate from each
/// root `CteExec`: multiple readers have independent result cursors but drive
/// one materialization.
pub(crate) struct CteProducer {
    seed: Box<dyn Executor>,
    recursive: Option<Box<dyn Executor>>,
    result: SharedCteStorage,
    iter_in: SharedCteStorage,
    iter_out: Option<CteStorage>,
    executor_opened: bool,
    open_error: Option<ExecError>,
    result_error: Option<ExecError>,
    is_distinct: bool,
    /// Go `hashTbl`: the rows already in the result.
    hash_tbl: ConcurrentMapHashTable,
    /// Go `hCtx`: every column is a key.
    h_ctx: HashContext,
    current_iteration: usize,
    has_limit: bool,
    limit_end: u64,
    context: StmtContext,
    max_chunk_size: usize,
    /// Go `corCols`: the outer values the seed and recursive parts read.
    cor_cols: Vec<tidb_expr::column::CorrelatedColumn>,
    /// Go `corColHashCodes`: those values when the result was last built.
    cor_col_hash_codes: Vec<Vec<u8>>,
    /// Go `cteProducer.memTracker` / `diskTracker`, labelled with the plan
    /// that builds the producer: every storage of the CTE attaches to them.
    storage_parents: Option<tidb_cteutil::CteStorageParents>,
}

impl CteProducer {
    /// Go `cteProducer.openProducer`'s trackers, which its storages attach to.
    pub(crate) fn with_storage_parents(mut self, parents: tidb_cteutil::CteStorageParents) -> Self {
        self.storage_parents = Some(parents);
        self
    }
}

/// Go `getCorColHashCode`: `codec.HashCode` of the bound value.
fn get_cor_col_hash_code(column: &tidb_expr::column::CorrelatedColumn) -> Vec<u8> {
    let value = column.data.as_ref().map_or(Datum::Null, |data| {
        data.read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    });
    tidb_codec::hash_code(&value)
}

impl CteProducer {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        seed: Box<dyn Executor>,
        recursive: Option<Box<dyn Executor>>,
        result: SharedCteStorage,
        iter_in: SharedCteStorage,
        is_distinct: bool,
        has_limit: bool,
        limit_end: u64,
        context: StmtContext,
        output_types: Vec<FieldType>,
        max_chunk_size: usize,
        cor_cols: Vec<tidb_expr::column::CorrelatedColumn>,
    ) -> Self {
        let key_col_idx = (0..output_types.len()).collect();
        let cor_col_hash_codes = cor_cols.iter().map(get_cor_col_hash_code).collect();
        Self {
            seed,
            recursive,
            result,
            iter_in,
            iter_out: None,
            executor_opened: false,
            open_error: None,
            result_error: None,
            is_distinct,
            hash_tbl: ConcurrentMapHashTable::new(),
            h_ctx: HashContext::new(output_types, key_col_idx, Vec::new()),
            current_iteration: 0,
            has_limit,
            limit_end,
            context,
            max_chunk_size,
            cor_cols,
            cor_col_hash_codes,
            storage_parents: None,
        }
    }

    /// Go `checkAndUpdateCorColHashCode`: whether an outer value this CTE
    /// reads changed since the result was built.
    fn check_and_update_cor_col_hash_code(&mut self) -> bool {
        let mut changed = false;
        for (column, code) in self.cor_cols.iter().zip(&mut self.cor_col_hash_codes) {
            let new_code = get_cor_col_hash_code(column);
            if new_code != *code {
                changed = true;
                *code = new_code;
            }
        }
        changed
    }

    /// Go `cteProducer.reset`: forget the result so the next reader builds
    /// it again.
    pub(crate) fn reset(&mut self) -> Result<(), ExecError> {
        self.current_iteration = 0;
        self.hash_tbl = ConcurrentMapHashTable::new();
        self.executor_opened = false;
        self.open_error = None;
        self.result_error = None;
        self.result.lock().unwrap().reopen()?;
        self.iter_in.lock().unwrap().reopen()
    }

    pub(crate) fn has_result(&self) -> bool {
        self.result.lock().unwrap().done()
    }

    fn open(&mut self) -> Result<(), ExecError> {
        if let Some(error) = &self.open_error {
            return Err(error.clone());
        }
        if self.has_result() || self.executor_opened {
            return Ok(());
        }
        let result: Result<(), ExecError> = (|| {
            self.seed.open()?;
            if let Some(recursive) = self.recursive.as_mut() {
                recursive.open()?;
                let mut iter_out = CteStorage::new(
                    recursive.ret_field_types().to_vec(),
                    self.max_chunk_size,
                    self.context.statement_memory(),
                );
                if let Some(parents) = &self.storage_parents {
                    iter_out = iter_out.with_parents(parents.clone());
                }
                iter_out.open_and_ref()?;
                self.iter_out = Some(iter_out);
            }
            self.hash_tbl = ConcurrentMapHashTable::new();
            Ok(())
        })();
        self.executor_opened = true;
        if let Err(error) = &result {
            self.open_error = Some(error.clone());
        }
        result
    }

    fn close(&mut self) -> Result<(), ExecError> {
        if !self.executor_opened {
            return Ok(());
        }
        if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/executor/mock_cte_exec_panic_avoid_deadlock")
            .is_some_and(|val| val.bool())
        {
            // Go mocks an oom panic, `ErrMemoryExceedForQuery` for error
            // identification in recovery work.
            std::panic::panic_any(tidb_exeerrors::ERR_MEMORY_EXCEED_FOR_QUERY.clone());
        }
        let mut first_error = Ok(());
        set_first_err(&mut first_error, self.seed.close(), "close seedExec err");
        if let Some(recursive) = self.recursive.as_mut() {
            set_first_err(&mut first_error, recursive.close(), "close recursiveExec err");
        }
        if let Some(mut iter_out) = self.iter_out.take() {
            set_first_err(&mut first_error, iter_out.deref_and_close(), "deref iterOutTbl err");
        }
        self.executor_opened = false;
        if !self.has_result() {
            // The result was never generated, so the next reader starts over.
            set_first_err(&mut first_error, self.reset(), "close cte producer error");
        }
        first_error
    }

    fn limit_done(&self, storage: &CteStorage) -> bool {
        self.has_limit && storage.num_rows() as u64 >= self.limit_end
    }

    /// Go `tryDedupAndAdd`: adds the chunk, its new rows alone for a UNION
    /// DISTINCT, and returns the chunk added.
    fn try_dedup_and_add(&mut self, mut chunk: Chunk, storage: &SharedCteStorage) -> Result<Chunk, ExecError> {
        let mut storage = storage.lock().unwrap();
        if self.is_distinct {
            self.deduplicate(&mut chunk, &storage)?;
        }
        storage.add_chunk(chunk.alias())?;
        Ok(chunk)
    }

    /// Go `deduplicate`: selects (`SetSel`) the chunk's rows that neither an
    /// earlier row of it nor the storage already holds.
    fn deduplicate(&mut self, chunk: &mut Chunk, storage: &CteStorage) -> Result<(), ExecError> {
        let num_rows = chunk.num_rows();
        if num_rows == 0 {
            return Ok(());
        }
        // Go `computeChunkHash`.
        self.h_ctx.hash_chunk(chunk, None, &[])?;
        // Filter the rows duplicated in the chunk.
        let mut chunk_hash_tbl = ConcurrentMapHashTable::new();
        let mut new_in_chunk = Vec::with_capacity(num_rows);
        for i in 0..num_rows {
            let (key, row) = (self.h_ctx.hash_vals[i].sum64(), chunk.get_row(i));
            let has_dup = self.check_has_dup(key, row, &chunk_hash_tbl, |ptr, equal| {
                equal(chunk.get_row(ptr.row_idx as usize))
            })?;
            if !has_dup {
                new_in_chunk.push(i);
                chunk_hash_tbl.put(key, RowPtr::new(0, i as u32));
            }
        }
        // Filter the rows duplicated in the storage.
        let chk_idx = storage.num_chunks() as u32;
        let mut sel = Vec::with_capacity(new_in_chunk.len());
        let mut chk_buf = storage.new_chunk();
        for i in new_in_chunk {
            let (key, row) = (self.h_ctx.hash_vals[i].sum64(), chunk.get_row(i));
            let has_dup = self.check_has_dup(key, row, &self.hash_tbl, |ptr, equal| {
                storage.with_row(ptr, &mut chk_buf, equal)?
            })?;
            if !has_dup {
                self.hash_tbl.put(key, RowPtr::new(chk_idx, sel.len() as u32));
                sel.push(chunk.sel().map_or(i, |sel| sel[i]));
            }
        }
        chunk.set_sel(Some(sel));
        Ok(())
    }

    /// Go `checkHasDup`: whether a row of `hash_tbl` equals `row`.
    /// `with_row` hands the row it finds at a place to the comparison.
    fn check_has_dup(
        &self,
        probe_key: u64,
        row: Row<'_>,
        hash_tbl: &ConcurrentMapHashTable,
        mut with_row: impl FnMut(RowPtr, &dyn Fn(Row<'_>) -> Result<bool, ExecError>) -> Result<bool, ExecError>,
    ) -> Result<bool, ExecError> {
        let HashContext { all_types, key_col_idx, .. } = &self.h_ctx;
        let equal = |matched: Row<'_>| {
            tidb_codec::equal_chunk_row(row, all_types, key_col_idx, matched, all_types, key_col_idx)
                .map_err(|error| hash_key_error(&error))
        };
        for ptr in hash_tbl.get(probe_key) {
            if with_row(ptr, &equal)? {
                return Ok(true);
            }
        }
        Ok(false)
    }

    fn compute_seed(&mut self) -> Result<(), ExecError> {
        tidb_failpoint::eval("github.com/pingcap/tidb/pkg/executor/testCTESeedPanic");
        self.current_iteration = 0;
        let iter_in = Arc::clone(&self.iter_in);
        iter_in.lock().unwrap().set_iter(0);
        let mut chunks = Vec::new();
        loop {
            if self.limit_done(&self.iter_in.lock().unwrap()) {
                break;
            }
            let mut chunk = self.seed.new_chunk();
            self.seed.next(&mut chunk)?;
            if chunk.num_rows() == 0 {
                break;
            }
            let chunk = self.try_dedup_and_add(chunk, &iter_in)?;
            chunks.push(chunk);
        }
        // Go: the result table starts empty, so the seed's chunks are added
        // as they are.
        for chunk in chunks {
            self.result.lock().unwrap().add_chunk(chunk)?;
        }
        self.current_iteration += 1;
        self.iter_in
            .lock()
            .unwrap()
            .set_iter(self.current_iteration);
        Ok(())
    }

    fn finish_iteration(&mut self) -> Result<(), ExecError> {
        let num_chunks = self
            .iter_out
            .as_ref()
            .ok_or_else(|| ExecError::internal("recursive CTE output storage is absent"))?
            .num_chunks();
        if self.is_distinct {
            // Go copies the chunks (`CopyConstruct`) before deduplicating.
            let chunks = {
                let output = self
                    .iter_out
                    .as_ref()
                    .ok_or_else(|| ExecError::internal("recursive CTE output storage is absent"))?;
                (0..num_chunks)
                    .map(|index| Ok(output.get_chunk(index)?.copy_construct()))
                    .collect::<Result<Vec<_>, ExecError>>()?
            };
            // The result and the next iteration's input hold the same
            // deduplicated chunk.
            let result = Arc::clone(&self.result);
            let mut admitted = Vec::with_capacity(chunks.len());
            for chunk in chunks {
                admitted.push(self.try_dedup_and_add(chunk, &result)?);
            }
            self.iter_in.lock().unwrap().reopen()?;
            for chunk in admitted {
                self.iter_in.lock().unwrap().add_chunk(chunk)?;
            }
        } else {
            // Go `setupTblsForNewIteration`: `resTbl` adds the very chunks
            // `iterOutTbl` holds.
            let output = self
                .iter_out
                .as_ref()
                .ok_or_else(|| ExecError::internal("recursive CTE output storage is absent"))?;
            for index in 0..num_chunks {
                let chunk = output.get_chunk(index)?;
                self.result.lock().unwrap().add_chunk(chunk)?;
            }
            self.iter_in.lock().unwrap().reopen()?;
            self.iter_in.lock().unwrap().swap_data(
                self.iter_out
                    .as_mut()
                    .ok_or_else(|| ExecError::internal("recursive CTE output storage is absent"))?,
            )?;
        }
        self.iter_out
            .as_mut()
            .ok_or_else(|| ExecError::internal("recursive CTE output storage is absent"))?
            .reopen()?;
        Ok(())
    }

    fn compute_recursive(&mut self) -> Result<(), ExecError> {
        tidb_failpoint::eval("github.com/pingcap/tidb/pkg/executor/testCTERecursivePanic");
        if self.recursive.is_none() || self.iter_in.lock().unwrap().num_chunks() == 0 {
            return Ok(());
        }
        if self.current_iteration > self.context.cte_max_recursion_depth() as usize {
            return Err(ExecError::Mysql(
                tidb_terror::MysqlError::from_terror(
                    &tidb_exeerrors::ERR_CTE_MAX_RECURSION_DEPTH
                        .gen_with_stack_by_args(&[(self.current_iteration as u64).into()]),
                ),
            ));
        }
        if self.limit_done(&self.result.lock().unwrap()) {
            return Ok(());
        }

        let mut iter_num: u64 = 0;
        loop {
            let mut chunk = self
                .recursive
                .as_ref()
                .ok_or_else(|| ExecError::internal("recursive CTE executor is absent"))?
                .new_chunk();
            self.recursive
                .as_mut()
                .ok_or_else(|| ExecError::internal("recursive CTE executor is absent"))?
                .next(&mut chunk)?;
            if chunk.num_rows() != 0 {
                self.iter_out
                    .as_mut()
                    .ok_or_else(|| ExecError::internal("recursive CTE output storage is absent"))?
                    .add_chunk(chunk)?;
                continue;
            }
            iter_num += 1;
            if let Some(max_iter) = tidb_failpoint::eval("github.com/pingcap/tidb/pkg/executor/assertIterTableSpillToDisk") {
                if iter_num > 0
                    && iter_num < max_iter.int() as u64
                    && self.iter_in.lock().unwrap().disk_bytes() == 0
                    && self.iter_out.as_ref().map_or(0, |output| output.disk_bytes()) == 0
                    && self.result.lock().unwrap().disk_bytes() == 0
                {
                    panic!("assert row container spill disk failed");
                }
            }

            self.finish_iteration()?;
            if self.limit_done(&self.result.lock().unwrap())
                || self.iter_in.lock().unwrap().num_chunks() == 0
            {
                break;
            }
            self.current_iteration += 1;
            self.iter_in
                .lock()
                .unwrap()
                .set_iter(self.current_iteration);
            if self.current_iteration > self.context.cte_max_recursion_depth() as usize {
                return Err(ExecError::Mysql(
                    tidb_terror::MysqlError::from_terror(
                        &tidb_exeerrors::ERR_CTE_MAX_RECURSION_DEPTH
                            .gen_with_stack_by_args(&[(self.current_iteration as u64).into()]),
                    ),
                ));
            }
            let recursive = self
                .recursive
                .as_mut()
                .ok_or_else(|| ExecError::internal("recursive CTE executor is absent"))?;
            recursive.close()?;
            recursive.open()?;
        }
        Ok(())
    }

    fn generate_result(&mut self) -> Result<(), ExecError> {
        if let Some(error) = &self.result_error {
            return Err(error.clone());
        }
        // Go computeSeedPart/computeRecursivePart turn panics into the error
        // cached by genCTEResult, before releasing shared materialization.
        let result = tidb_driver_error::panic_recovery::recover_worker_panic(|| {
            self.compute_seed().and_then(|()| self.compute_recursive())
        });
        if tidb_cteutil::test_cte_storage_spill() {
            self.result.lock().unwrap().wait_for_test();
            self.iter_in.lock().unwrap().wait_for_test();
            if let Some(iter_out) = &self.iter_out {
                iter_out.wait_for_test();
            }
        }
        match result {
            Ok(()) => {
                self.result.lock().unwrap().set_done();
                Ok(())
            }
            Err(error) => {
                self.result.lock().unwrap().set_error(format!("{error:?}"));
                self.result_error = Some(error.clone());
                Err(error)
            }
        }
    }
}

/// Go `CTEExec`: one reader cursor over the producer's shared complete result.
pub(crate) struct CteExec {
    meta: ExecutorMeta,
    producer: SharedCteProducer,
    chunk_index: usize,
    cursor: u64,
    met_first_batch: bool,
    has_limit: bool,
    limit_begin: u64,
    limit_end: u64,
}

impl CteExec {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        meta: ExecutorMeta,
        producer: SharedCteProducer,
        has_limit: bool,
        limit_begin: u64,
        limit_end: u64,
    ) -> Self {
        Self {
            meta,
            producer,
            chunk_index: 0,
            cursor: 0,
            met_first_batch: false,
            has_limit,
            limit_begin,
            limit_end,
        }
    }

    fn reset(&mut self) {
        self.chunk_index = 0;
        self.cursor = 0;
        self.met_first_batch = false;
    }

    fn next_unlimited(&mut self, req: &mut Chunk) -> Result<(), ExecError> {
        let chunk = {
            let producer = self.producer.lock().unwrap();
            let result = producer.result.lock().unwrap();
            if self.chunk_index >= result.num_chunks() {
                return Ok(());
            }
            let chunk = result.get_chunk(self.chunk_index)?.copy_construct_sel();
            chunk
        };
        *req = chunk;
        self.chunk_index += 1;
        Ok(())
    }

    fn next_limited(&mut self, req: &mut Chunk) -> Result<(), ExecError> {
        if !self.met_first_batch {
            loop {
                let chunk = {
                    let producer = self.producer.lock().unwrap();
                    let result = producer.result.lock().unwrap();
                    if self.chunk_index >= result.num_chunks() {
                        return Ok(());
                    }
                    let chunk = result.get_chunk(self.chunk_index)?.copy_construct_sel();
                    chunk
                };
                self.chunk_index += 1;
                let rows = chunk.num_rows() as u64;
                let new_cursor = self.cursor.saturating_add(rows);
                if new_cursor >= self.limit_begin {
                    self.met_first_batch = true;
                    let begin = self.limit_begin.saturating_sub(self.cursor).min(rows);
                    let end = if new_cursor > self.limit_end {
                        self.limit_end.saturating_sub(self.cursor).min(rows)
                    } else {
                        rows
                    };
                    self.cursor = self.cursor.saturating_add(end);
                    if begin != end {
                        req.append_range_from(&chunk, begin as usize, end as usize);
                        return Ok(());
                    }
                    break;
                }
                self.cursor = new_cursor;
            }
        }

        let chunk = {
            let producer = self.producer.lock().unwrap();
            let result = producer.result.lock().unwrap();
            if self.chunk_index >= result.num_chunks() || self.cursor >= self.limit_end {
                return Ok(());
            }
            let chunk = result.get_chunk(self.chunk_index)?.copy_construct_sel();
            chunk
        };
        self.chunk_index += 1;
        let rows = (chunk.num_rows() as u64).min(self.limit_end - self.cursor);
        if rows == chunk.num_rows() as u64 {
            *req = chunk;
        } else {
            req.append_range_from(&chunk, 0, rows as usize);
        }
        self.cursor += rows;
        Ok(())
    }
}

impl Executor for CteExec {
    fn open(&mut self) -> Result<(), ExecError> {
        self.reset();
        let mut producer = self.producer.lock().unwrap();
        // Go `CTEExec.Open`: under an Apply, a new outer row that changes a
        // correlated value invalidates the result built for the last one.
        if producer.check_and_update_cor_col_hash_code() {
            producer.reset()?;
        }
        producer.open()
    }

    fn next(&mut self, req: &mut Chunk) -> Result<(), ExecError> {
        req.reset();
        {
            let mut producer = self.producer.lock().unwrap();
            if !producer.has_result() {
                if !producer.executor_opened {
                    producer.open()?;
                }
                producer.generate_result()?;
            }
        }
        if self.has_limit {
            self.next_limited(req)
        } else {
            self.next_unlimited(req)
        }
    }

    fn close(&mut self) -> Result<(), ExecError> {
        self.producer.lock().unwrap().close()
    }

    fn schema(&self) -> &Schema {
        self.meta.schema()
    }

    fn ret_field_types(&self) -> &[FieldType] {
        self.meta.ret_field_types()
    }

    fn init_cap(&self) -> usize {
        self.meta.init_cap()
    }

    fn max_chunk_size(&self) -> usize {
        self.meta.max_chunk_size()
    }

    fn new_chunk(&self) -> Chunk {
        self.meta.new_chunk()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tidb_executor_internal_exec::RowCount;

    struct CteInput {
        meta: ExecutorMeta,
        panic_on_next: bool,
        calls: RowCount,
    }

    impl Executor for CteInput {
        fn open(&mut self) -> Result<(), ExecError> {
            Ok(())
        }
        fn close(&mut self) -> Result<(), ExecError> {
            Ok(())
        }
        fn next(&mut self, req: &mut Chunk) -> Result<(), ExecError> {
            self.calls.set(self.calls.get() + 1);
            assert!(!self.panic_on_next, "CTE input panic");
            req.reset();
            req.set_num_virtual_rows(usize::from(self.calls.get() == 1));
            Ok(())
        }
        fn schema(&self) -> &Schema {
            self.meta.schema()
        }
        fn ret_field_types(&self) -> &[FieldType] {
            self.meta.ret_field_types()
        }
        fn init_cap(&self) -> usize {
            self.meta.init_cap()
        }
        fn max_chunk_size(&self) -> usize {
            self.meta.max_chunk_size()
        }
        fn new_chunk(&self) -> Chunk {
            self.meta.new_chunk()
        }
    }

    /// Go computeSeedPart/computeRecursivePart recover and genCTEResult
    /// caches the error. Other readers and Close still acquire the same lock.
    #[test]
    fn cte_input_panic_is_cached_and_does_not_poison_shared_producer() {
        for recursive_panic in [false, true] {
            let context = StmtContext::for_query();
            let meta = ExecutorMeta::new(Schema::new(vec![]), 1, 32, 1024);
            let storage = || {
                let mut storage = CteStorage::new(vec![], 1024, context.statement_memory());
                storage.open_and_ref().unwrap();
                Arc::new(Mutex::new(storage))
            };
            let failed_calls = RowCount::default();
            let input = |panic_on_next| {
                Box::new(CteInput {
                    meta: meta.clone(),
                    panic_on_next,
                    calls: if panic_on_next {
                        failed_calls.clone()
                    } else {
                        RowCount::default()
                    },
                }) as Box<dyn Executor>
            };
            let producer = Arc::new(Mutex::new(CteProducer::new(
                input(!recursive_panic),
                recursive_panic.then(|| input(true)),
                storage(),
                storage(),
                false,
                false,
                0,
                context.clone(),
                vec![],
                1024,
                Vec::new(),
            )));
            let mut reader = CteExec::new(meta.clone(), producer.clone(), false, 0, 0);
            reader.open().unwrap();
            let mut output = reader.new_chunk();
            let first = tidb_driver_error::panic_recovery::recover_worker_panic(|| reader.next(&mut output));
            assert!(
                matches!(first, Err(ExecError::Internal(ref message)) if message.contains("CTE input panic"))
            );
            assert!(
                !producer.is_poisoned(),
                "a recovered child panic must not poison CTE ownership"
            );
            let mut peer = CteExec::new(meta, producer.clone(), false, 0, 0);
            peer.open().unwrap();
            let second = peer.next(&mut output);
            assert!(
                matches!(second, Err(ExecError::Internal(ref message)) if message.contains("CTE input panic"))
            );
            assert_eq!(
                failed_calls.get(),
                1,
                "another reader sees the cached error"
            );
            reader.close().unwrap();
            peer.close().unwrap();
            assert!(!producer.lock().unwrap().executor_opened);
        }
    }
}
