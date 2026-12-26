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
// See the License for the specific language governing permissions and
// limitations under the License.

//! Go `RuntimeFilter` (`physicalop/physical_plan_misc.go`): the filter a
//! TiFlash hash join builds from its build side and a table scan of the same
//! fragment applies. Go's build node and target node share one filter object;
//! here both hold a copy made when the generator finishes.

use tidb_hack::collect::CollectResults;
use tidb_expr::column::Column;
use tidb_expr::expr_to_pb::PbConverter;
use tidb_expr::expression::Expression;
use tidb_planner_core_base::PlanError;
use tidb_proto::tipb;
use tidb_variable::session_vars::{RuntimeFilterMode, RuntimeFilterType};

use crate::to_pb::{expression_string, BuildPbContext};

/// Go `RuntimeFilter`.
#[derive(Clone, Debug)]
pub struct RuntimeFilter {
    /// Go `id`: unique in one query plan.
    pub id: i32,
    /// Go `srcExprList`: the join key of the build side.
    pub src_expr_list: Vec<Column>,
    /// Go `targetExprList`: the columns the filter was assigned to.
    pub target_expr_list: Vec<Column>,
    /// Go `rfType`.
    pub rf_type: RuntimeFilterType,
    /// Go `RfMode`.
    pub rf_mode: RuntimeFilterMode,
    /// Go `buildNodeID`.
    pub build_node_id: i32,
    /// Go `targetNodeID`.
    pub target_node_id: i32,
}

/// Go `maxWaitTimeMs` of a scan that has runtime filters.
const MAX_WAIT_TIME_MS: i32 = 10000;

/// Go `PhysicalTableScan.maxWaitTimeMs`: zero without runtime filters.
#[must_use]
pub fn max_wait_time_ms(runtime_filter_list: &[RuntimeFilter]) -> i32 {
    if runtime_filter_list.is_empty() { 0 } else { MAX_WAIT_TIME_MS }
}

impl RuntimeFilter {
    /// Go `RuntimeFilter.ExplainInfo(isBuildNode, ctx)`, `column` being
    /// `Column.ExplainInfo`.
    #[must_use]
    pub fn explain_info(&self, is_build_node: bool, column: impl Fn(&Column) -> String) -> String {
        let (arrow, exprs) =
            if is_build_node { ("<-", &self.src_expr_list) } else { ("->", &self.target_expr_list) };
        let exprs = exprs.iter().map(column).collect::<Vec<_>>().join(",");
        format!("{}[{}] {arrow} {exprs}", self.id, self.rf_type.as_str())
    }

    /// Go `RuntimeFilter.ToPB`.
    fn to_pb(&self, ctx: &BuildPbContext<'_>) -> Result<tipb::RuntimeFilter, PlanError> {
        let to_list = |columns: &[Column], side: &str| {
            columns
                .iter()
                .map(|column| {
                    let expr = Expression::Column(column.clone());
                    PbConverter::new(ctx.expr_ctx, true, &ctx.expr_ctx.time_zone()).expr_to_pb(&expr).ok_or_else(|| {
                        PlanError::from(tidb_plannererrors::ERR_INTERNAL.gen_with_stack(format!(
                            "failed to transform {side} expr {} to pb in runtime filter",
                            expression_string(ctx, &expr)
                        )))
                    })
                })
                .collect_results()
        };
        Ok(tipb::RuntimeFilter {
            id: Some(self.id),
            source_expr_list: to_list(&self.src_expr_list, "src")?,
            target_expr_list: to_list(&self.target_expr_list, "target")?,
            source_executor_id: Some(self.build_node_id.to_string()),
            target_executor_id: Some(self.target_node_id.to_string()),
            rf_type: Some(match self.rf_type {
                RuntimeFilterType::In => tipb::RuntimeFilterType::In,
                RuntimeFilterType::MinMax => tipb::RuntimeFilterType::MinMax,
            } as i32),
            rf_mode: Some(match self.rf_mode {
                RuntimeFilterMode::Global => tipb::RuntimeFilterMode::Global,
                RuntimeFilterMode::Off | RuntimeFilterMode::Local => tipb::RuntimeFilterMode::Local,
            } as i32),
        })
    }
}

/// Go `RuntimeFilterListToPB`.
///
/// # Errors
/// A column has no PB form.
pub fn runtime_filter_list_to_pb(
    ctx: &BuildPbContext<'_>,
    runtime_filter_list: &[RuntimeFilter],
) -> Result<Vec<tipb::RuntimeFilter>, PlanError> {
    runtime_filter_list.iter().map(|filter| filter.to_pb(ctx)).collect_results()
}
