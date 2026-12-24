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

//! The DAG a reader pushes down, kept with its cached plan.
//!
//! Go builds and marshals `dagPB` for every execution. Its bytes depend on the
//! plan and on a few of the statement's settings, not on the statement's
//! values, as long as no pushed-down expression holds a parameter: the ranges
//! a parameter moves are beside the DAG, not in it. So a cached plan encodes
//! it once and sends the same bytes until a setting it reads changes.

use std::sync::{Arc, Mutex, PoisonError};

use tidb_driver_error::ExecError;
use tidb_expr::expression::Expression;
use tidb_expression_aggregation::AggFuncDesc;
use tidb_kv::store_type::StoreType;
use tidb_planner_core_operator_physicalop::PhysicalPlan;
use tidb_proto::tipb;

use crate::cop_reader::PreparedTableReadDag;

/// A reader's `dagPB`, and its encoding every unchanged request sends.
pub(crate) struct ReaderDag {
    pub request: tipb::DagRequest,
    pub encoded: PreparedTableReadDag,
}

impl ReaderDag {
    /// Encodes `request`.
    ///
    /// # Errors
    /// The encoder panicked.
    pub fn new(request: tipb::DagRequest) -> Result<Self, ExecError> {
        let encoded = PreparedTableReadDag::new(&request).map_err(|error| ExecError::Internal(error.into()))?;
        Ok(Self { request, encoded })
    }
}

/// Everything outside the plan that [`crate::builder_utils::construct_dag_req`]
/// reads for the TiKV store. The two shared values compare by identity: the
/// session makes a new one when a variable or the blacklist changes.
#[derive(Clone)]
struct DagKey {
    schema_version: i64,
    physical_table_id: i64,
    output_columns: usize,
    vars: Arc<tidb_sessionctx::StmtVars>,
    expr_pushdown_blacklist: Arc<std::collections::HashMap<String, u32>>,
    time_zone: tidb_datatype::SessionTimeZone,
    location: tidb_datatype::SessionTimeZone,
    /// Go `timeutil.Zone`'s offset is the one now in force.
    location_offset: i64,
    push_down_flags: u64,
    div_precision_increment: u32,
    collect_execution_summaries: bool,
    enable_chunk_rpc: bool,
    tiflash_fast_scan: bool,
    in_explain_stmt: bool,
}

impl PartialEq for DagKey {
    fn eq(&self, other: &Self) -> bool {
        self.schema_version == other.schema_version
            && self.physical_table_id == other.physical_table_id
            && self.output_columns == other.output_columns
            && Arc::ptr_eq(&self.vars, &other.vars)
            && Arc::ptr_eq(&self.expr_pushdown_blacklist, &other.expr_pushdown_blacklist)
            && self.push_down_flags == other.push_down_flags
            && self.div_precision_increment == other.div_precision_increment
            && self.collect_execution_summaries == other.collect_execution_summaries
            && self.enable_chunk_rpc == other.enable_chunk_rpc
            && self.tiflash_fast_scan == other.tiflash_fast_scan
            && self.in_explain_stmt == other.in_explain_stmt
            && self.location_offset == other.location_offset
            && self.time_zone == other.time_zone
            && self.location == other.location
    }
}

/// The last DAG a plan encoded, and what it read.
#[derive(Default)]
pub(crate) struct DagMemo(Mutex<Option<(DagKey, Arc<ReaderDag>)>>);

/// The table a reader's DAG scans, and what it answers.
#[derive(Clone, Copy)]
pub(crate) struct ReaderShape {
    pub schema_version: i64,
    pub physical_table_id: i64,
    pub output_columns: usize,
}

impl DagMemo {
    /// The kept DAG of `plans` when this statement would build the same one,
    /// else `build`'s, kept when a later execution can send it.
    ///
    /// # Errors
    /// `build`'s.
    pub fn get_or_build<'p>(
        &self,
        ctx: &crate::StmtContext,
        statement: &tidb_distsql::remote_scan::PushdownStatementContext,
        shape: ReaderShape,
        plans: impl FnOnce() -> Vec<&'p PhysicalPlan>,
        build: impl FnOnce(&[&'p PhysicalPlan]) -> Result<ReaderDag, ExecError>,
    ) -> Result<Arc<ReaderDag>, ExecError> {
        let key = DagKey {
            schema_version: shape.schema_version,
            physical_table_id: shape.physical_table_id,
            output_columns: shape.output_columns,
            vars: Arc::clone(ctx.stmt_vars()),
            expr_pushdown_blacklist: Arc::clone(ctx.shared_expr_pushdown_blacklist()),
            time_zone: statement.time_zone.clone(),
            location: statement.location.clone(),
            location_offset: statement.location.offset_now(),
            push_down_flags: statement.push_down_flags,
            div_precision_increment: statement.div_precision_increment,
            collect_execution_summaries: ctx.cop_response_sink().is_some(),
            enable_chunk_rpc: crate::builder_utils::enable_chunk_rpc(ctx),
            tiflash_fast_scan: ctx.tiflash_fast_scan(),
            in_explain_stmt: ctx.in_explain_stmt(),
        };
        if let Some((kept, dag)) = &*self.0.lock().unwrap_or_else(PoisonError::into_inner) {
            if *kept == key {
                return Ok(Arc::clone(dag));
            }
        }
        let plans = plans();
        let dag = Arc::new(build(&plans)?);
        if plans.iter().all(|plan| encodes_no_value_of_one_execution(plan)) {
            *self.0.lock().unwrap_or_else(PoisonError::into_inner) = Some((key, Arc::clone(&dag)));
        }
        Ok(dag)
    }
}

/// Whether `plan`'s `ToPB` for TiKV reads nothing an execution binds: no
/// parameter, deferred value or outer row. An operator not named here is
/// encoded anew each time.
fn encodes_no_value_of_one_execution(plan: &PhysicalPlan) -> bool {
    match plan {
        PhysicalPlan::TableScan(scan) => {
            scan.store_type != StoreType::TiFlash && are_fixed(&scan.late_materialization_filter_condition)
        }
        PhysicalPlan::Selection(selection) => are_fixed(&selection.conditions),
        PhysicalPlan::Projection(projection) => are_fixed(&projection.exprs),
        PhysicalPlan::HashAgg(agg) => are_fixed(&agg.group_by_items) && agg.agg_funcs.iter().all(is_fixed_agg),
        PhysicalPlan::StreamAgg(agg) => are_fixed(&agg.group_by_items) && agg.agg_funcs.iter().all(is_fixed_agg),
        _ => false,
    }
}

fn is_fixed_agg(agg: &AggFuncDesc) -> bool {
    are_fixed(&agg.base.args) && agg.order_by_items.iter().all(|item| is_fixed(&item.expr))
}

fn are_fixed(exprs: &[Expression]) -> bool {
    exprs.iter().all(is_fixed)
}

fn is_fixed(expr: &Expression) -> bool {
    match expr {
        Expression::Column(_) => true,
        Expression::Constant(constant) => constant.literal_value().is_some(),
        Expression::ScalarFunction(function) => are_fixed(function.get_args()),
        Expression::CorrelatedColumn(_) | Expression::ScalarSubQuery(_) => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tidb_datatype::{Datum, FieldType, FieldTypeCode};
    use tidb_planner_core_operator_physicalop::{PhysicalSelection, PhysicalTableScan, PlanBox};

    fn scan() -> PhysicalPlan {
        PhysicalPlan::TableScan(PlanBox::new(PhysicalTableScan::default()))
    }

    fn filter(param_marker: Option<tidb_expr::constant::ParamMarker>) -> PhysicalPlan {
        let mut constant = tidb_expr::constant::Constant::new(Datum::Int(1), FieldType::new(FieldTypeCode::LongLong));
        constant.param_marker = param_marker;
        PhysicalPlan::Selection(PlanBox::new(PhysicalSelection {
            conditions: vec![Expression::Constant(constant)].into(),
            ..Default::default()
        }))
    }

    /// Asks `memo` for the DAG of `plans`; whether it had to be built.
    fn built(memo: &DagMemo, ctx: &crate::StmtContext, shape: ReaderShape, plans: &[&PhysicalPlan]) -> bool {
        let statement = crate::remote_scan::pushdown_statement_context(ctx);
        let mut built = false;
        memo.get_or_build(ctx, &statement, shape, || plans.to_vec(), |_| {
            built = true;
            ReaderDag::new(tipb::DagRequest::default())
        })
        .unwrap();
        built
    }

    const SHAPE: ReaderShape = ReaderShape { schema_version: 1, physical_table_id: 7, output_columns: 2 };

    /// A plan encodes its DAG once, and again when the schema, the table or
    /// a session setting the DAG reads changes.
    #[test]
    fn a_dag_is_kept_until_something_it_reads_changes() {
        let (memo, scan, fixed) = (DagMemo::default(), scan(), filter(None));
        let plans = [&scan, &fixed];
        let ctx = crate::StmtContext::for_query();
        assert!(built(&memo, &ctx, SHAPE, &plans));
        assert!(!built(&memo, &ctx, SHAPE, &plans));
        assert!(!built(&memo, &crate::StmtContext::for_query(), SHAPE, &plans));

        for shape in [
            ReaderShape { schema_version: 2, ..SHAPE },
            ReaderShape { physical_table_id: 8, ..SHAPE },
            ReaderShape { output_columns: 1, ..SHAPE },
        ] {
            assert!(built(&memo, &ctx, shape, &plans));
        }
        assert!(built(&memo, &ctx, SHAPE, &plans));
        let zone = tidb_datatype::SessionTimeZone::Fixed { name: "+08:00".into(), offset_secs: 28800 };
        assert!(built(&memo, &ctx.clone().with_lazy_clock(None, zone), SHAPE, &plans));
        assert!(built(&memo, &ctx, SHAPE, &plans));
        let vars = Arc::new(tidb_sessionctx::StmtVars::clone(ctx.stmt_vars()));
        assert!(built(&memo, &ctx.with_stmt_vars(&vars), SHAPE, &plans));
    }

    /// A DAG holding a parameter's value is another one in the next
    /// execution, so it is encoded each time.
    #[test]
    fn a_dag_holding_a_parameter_is_never_kept() {
        let (memo, scan, bound) = (DagMemo::default(), scan(), filter(Some(tidb_expr::constant::ParamMarker { order: 0 })));
        let ctx = crate::StmtContext::for_query();
        for _ in 0..2 {
            assert!(built(&memo, &ctx, SHAPE, &[&scan, &bound]));
        }
    }
}
