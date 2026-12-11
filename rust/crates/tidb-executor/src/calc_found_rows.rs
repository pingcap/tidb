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

//! Go `pkg/executor/calc_found_rows.go`.

use tidb_chunk::chunk::Chunk;
use tidb_datatype::FieldType;
use tidb_driver_error::ExecError;
use tidb_executor_internal_exec::{Executor, ExecutorMeta};
use tidb_expr::schema::Schema;

use crate::physical_cte::SharedCteProducer;

/// Go `CalcFoundRowsExec`: streams the data child, then evaluates the count
/// before EOF. Both branches use the statement's transaction context.
/// Deferring count until EOF avoids delaying the first result row and does
/// not publish a total for an error or an early close.
pub struct CalcFoundRowsExec {
    meta: ExecutorMeta,
    data: Box<dyn Executor>,
    count: Box<dyn Executor>,
    /// Go `StmtCtx.CTEStorageMap`'s producers, which
    /// `releaseDataCTEStorage` resets once the data branch is done.
    cte_producers: Vec<SharedCteProducer>,
    closed: bool,
    count_opened: bool,
    data_opened: bool,
    done: bool,
    found_rows: u64,
}

impl CalcFoundRowsExec {
    /// Go `executorBuilder.buildCalcFoundRows`' executor.
    pub(crate) fn new(
        meta: ExecutorMeta,
        data: Box<dyn Executor>,
        count: Box<dyn Executor>,
        cte_producers: Vec<SharedCteProducer>,
    ) -> Self {
        Self {
            meta,
            data,
            count,
            cte_producers,
            closed: false,
            count_opened: false,
            data_opened: false,
            done: false,
            found_rows: 0,
        }
    }

    /// Go `releaseDataCTEStorage`: drops completed data-branch results before
    /// count starts. This executor is at the root of the query (possibly
    /// under EXPLAIN), so no other CTE consumer remains active once the data
    /// child has been closed. Resetting completed producers leaves the
    /// unopened count branch intact while avoiding overlapping both
    /// branches' materialized data.
    fn release_data_cte_storage(&mut self) -> Result<(), ExecError> {
        for producer in &self.cte_producers {
            let mut producer = producer
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if !producer.has_result() {
                continue;
            }
            producer.reset()?;
        }
        Ok(())
    }
}

impl Executor for CalcFoundRowsExec {
    fn open(&mut self) -> Result<(), ExecError> {
        self.closed = false;
        self.count_opened = false;
        self.data_opened = true;
        self.done = false;
        self.found_rows = 0;
        self.data.open()
    }

    fn next(&mut self, req: &mut Chunk) -> Result<(), ExecError> {
        req.reset();
        // Go `context.Canceled`.
        if self.closed {
            return Err(ExecError::internal("context canceled"));
        }
        if self.done {
            return Ok(());
        }
        self.data.next(req)?;
        if req.num_rows() != 0 {
            return Ok(());
        }
        self.data_opened = false;
        self.data.close()?;
        self.release_data_cte_storage()?;
        tidb_failpoint::inject_call(
            "github.com/pingcap/tidb/pkg/executor/afterCalcFoundRowsData",
            &mut (),
        );
        self.count_opened = true;
        self.count.open()?;
        let mut chk = self.count.new_chunk();
        self.count.next(&mut chk)?;
        if chk.num_rows() != 1 || chk.get_row(0).is_null(0) {
            return Err(ExecError::internal(
                "SQL_CALC_FOUND_ROWS count plan did not produce a count",
            ));
        }
        let total = chk.get_row(0).get_int64(0) as u64;
        self.count_opened = false;
        self.count.close()?;
        self.found_rows = total;
        self.done = true;
        Ok(())
    }

    fn found_rows(&self) -> Option<u64> {
        self.done.then_some(self.found_rows)
    }

    fn close(&mut self) -> Result<(), ExecError> {
        self.closed = true;
        if self.count_opened {
            self.count_opened = false;
            return self.count.close();
        }
        if self.data_opened {
            self.data_opened = false;
            return self.data.close();
        }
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
