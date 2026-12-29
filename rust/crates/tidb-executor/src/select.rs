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

//! Go `pkg/executor/select.go`.

use tidb_planner_core_operator_physicalop::PhysicalPlan;
use tidb_infoschema::SessionExtendedInfoSchema;
use crate::driver::DriverError;
use crate::adapter::exec_stmt::build;
use crate::mem_table_retrieval::prepare_execution_plan;

/// Go `executor.Start`: the backend components.
pub fn start() {
    tidb_pdhelper::GLOBAL_PD_HELPER.start();
}

/// Go `executor.Stop`.
pub fn stop() {
    tidb_pdhelper::GLOBAL_PD_HELPER.stop();
}

/// Go `executor.EvalSubqueryFirstRow` (`pkg/executor/select.go:598`): build
/// the separately evaluated child, pull ONE chunk, and hand back its first
/// row together with whether any row came back.
///
/// The child is a scalar subquery's `MaxOneRow` (one NULL row when the inner
/// query matched nothing, 1242 when it matched more than one) or an `EXISTS`
/// child whose row count is the whole answer. Nothing is retained: the caller
/// keeps the physical tree for the EXPLAIN root, so this borrows it.
pub(crate) fn eval_subquery_first_row(
    physical: &mut PhysicalPlan,
    catalog: &SessionExtendedInfoSchema,
    ctx: &crate::StmtContext,
) -> Result<(Vec<tidb_datatype::Datum>, bool), DriverError> {
    if ctx.optimizer_fix_control().get_bool_with_default(tidb_fixcontrol::FIX_43817, false) {
        return Err(DriverError::Mysql(crate::MysqlError::unknown(
            "evaluate non-correlated sub-queries during optimization phase is not allowed by fix-control 43817",
        )));
    }
    let begin = tidb_goruntime::time::Instant::now();
    let region = tidb_tracing::start_thread_region_ex("executor.EvalSubQuery");
    let evaluated = eval_first_row(physical, catalog, ctx);
    region.end();
    // Go's deferred function, error or not: the row is a constant no later
    // EXECUTE may reuse.
    tidb_exprctx::Columns::set_skip_plan_cache(ctx, "query has uncorrelated sub-queries is un-cacheable");
    ctx.phase_durations().add_preprocess_sub_query(begin.elapsed());
    evaluated
}

/// Go `EvalSubqueryFirstRow` under its deferred accounting.
fn eval_first_row(
    physical: &mut PhysicalPlan,
    catalog: &SessionExtendedInfoSchema,
    ctx: &crate::StmtContext,
) -> Result<(Vec<tidb_datatype::Datum>, bool), DriverError> {
    prepare_execution_plan(physical, catalog, ctx)?;
    ctx.count_subquery_keys(|| std::sync::Arc::new(crate::adapter::SubqueryKeyCounter::default()));
    let mut root = build(physical, catalog, ctx)?;
    let types = root.ret_field_types().to_vec();
    let result: Result<(Vec<tidb_datatype::Datum>, bool), DriverError> = (|| {
        root.open()?;
        let mut req = root.new_chunk();
        crate::driver::next_executor(root.as_mut(), &mut req, &ctx.statement_memory())?;
        if req.num_rows() == 0 {
            return Ok((Vec::new(), false));
        }
        Ok((req.get_row(0).get_datum_row(&types), true))
    })();
    let close_result = root.close().map_err(DriverError::from);
    // Go `EvalSubqueryFirstRow`: an Open or Next error is
    // `StmtCtx.RedactExecError(err)`.
    let row = result.map_err(|error| crate::adapter::redact_exec_error(ctx, error))?;
    close_result?;
    Ok(row)
}
