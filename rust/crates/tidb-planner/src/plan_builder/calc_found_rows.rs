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

//! Go `pkg/planner/core/calc_found_rows.go`'s `PlanBuilder` half:
//! `buildSelectWithFoundRows` and `checkViewForFoundRows`.

use std::collections::BTreeMap;

use tidb_ast::{Expr, QueryStmt, SelectStmt};
use tidb_expr::expression::Expression;
use tidb_expr::schema::Schema;
use tidb_exprctx::Columns;
use tidb_planner_core_base::PlanError;
use tidb_planner_core_operator_logicalop::projection::LogicalProjection;
use tidb_planner_core_operator_logicalop::LogicalPlan;

use super::{PlanBuilder, TableSource};
use crate::calc_found_rows::UnsupportedCalcFoundRows;

impl<S: TableSource, C: Columns> PlanBuilder<'_, S, C> {
    /// Go `shouldCalcFoundRows`: whether this SELECT builds a count branch.
    pub(crate) fn should_calc_found_rows(&self, select: &SelectStmt) -> bool {
        select.calc_found_rows
            && self
                .found_rows_stmt_ctx
                .as_ref()
                .is_some_and(|ctx| !ctx.ignore_calc_found_rows())
    }

    /// Go `PlanBuilder.buildSelectWithFoundRows`: the data plan, and in
    /// [`Self::found_rows_plan`] the count of its unlimited output.
    ///
    /// # Errors
    ///
    /// Either branch's build error.
    pub(crate) fn build_select_with_found_rows(
        &mut self,
        select: &SelectStmt,
    ) -> Result<LogicalPlan, PlanError> {
        self.building_found_rows = true;
        let result = self.build_select_with_found_rows_inner(select);
        self.building_found_rows = false;
        result
    }

    fn build_select_with_found_rows_inner(
        &mut self,
        select: &SelectStmt,
    ) -> Result<LogicalPlan, PlanError> {
        let mut count_select = select.clone();
        count_select.limit = None;
        count_select.order_by = Vec::new();
        // Preserve the query's aggregation when it comes only from ORDER BY.
        // TiDB accepts SELECT 1 FROM t ORDER BY COUNT(*) in permissive mode;
        // removing ORDER BY changes its one-row result into one row per input
        // row, causing the count branch to report the wrong total.
        if super::insert_on_duplicate::detect_select_agg(select)
            && !super::insert_on_duplicate::detect_select_agg(&count_select)
        {
            count_select.order_by.clone_from(&select.order_by);
        }
        // Build the data branch first so view-triggered noop fallback skips
        // the count branch altogether and never evaluates non-correlated
        // subqueries twice.
        let plan = self.build_query_stmt(&QueryStmt::Select(Box::new(select.clone())), false)?;
        if self
            .found_rows_stmt_ctx
            .as_ref()
            .is_none_or(tidb_sessionctx::StmtContext::ignore_calc_found_rows)
        {
            return Ok(plan);
        }
        // Each branch binds its own columns: Go clears `colMapper` and
        // `correlatedAggMapper` (here the markers are per build) and the
        // current block's ROLLUP expand.
        self.current_block_expand = None;
        let count = self.build_query_stmt(&QueryStmt::Select(Box::new(count_select)), false)?;
        let count_agg = Expr::Aggregate {
            name: "COUNT".to_owned(),
            written: None,
            distinct: false,
            args: vec![Expr::Int("1".to_owned())],
        };
        let (count, _) =
            self.build_aggregation(count, &[count_agg], Vec::new(), &BTreeMap::new())?;
        // buildAggregation also exposes FIRST_ROW expressions for its input
        // columns. Retain only COUNT, allowing normal column pruning to
        // discard those inputs.
        let count_column = count
            .schema()
            .and_then(|schema| schema.columns.first().cloned())
            .ok_or_else(|| PlanError::internal("SQL_CALC_FOUND_ROWS count has no column"))?;
        let names = count.output_names().iter().take(1).cloned().collect();
        // Go `LogicalProjection{...}.Init(b.ctx, b.getSelectOffset())`.
        let mut projection = LogicalProjection::new(
            tidb_planner_core_operator_logicalop::BaseLogicalPlan::new(
                self.plan_ids,
                LogicalProjection::TYPE,
                self.select_offset(),
            ),
            vec![Expression::Column(count_column.clone())],
        );
        projection.base.set_children(vec![count]);
        projection
            .base
            .base
            .set_schema(Some(Schema::new(vec![count_column])));
        projection.base.base.set_output_names(names);
        self.found_rows_plan = Some(LogicalPlan::Projection(projection));
        Ok(plan)
    }

    /// Go `PlanBuilder.checkViewForFoundRows`: an expanded view definition,
    /// validated while building a `SQL_CALC_FOUND_ROWS` plan.
    ///
    /// # Errors
    ///
    /// A rejected shape's error under `tidb_enable_noop_functions = OFF`.
    pub(crate) fn check_view_for_found_rows(&self, view: &QueryStmt) -> Result<(), PlanError> {
        let Some(ctx) = &self.found_rows_stmt_ctx else {
            return Ok(());
        };
        if ctx.ignore_calc_found_rows() {
            return Ok(());
        }
        if let Some(UnsupportedCalcFoundRows::Ignore(warning)) =
            crate::calc_found_rows::check_found_rows_view(ctx.noop_funcs_mode(), view)?
        {
            ctx.set_ignore_calc_found_rows();
            if let Some(warning) = warning {
                ctx.append_warning_once_parts(
                    tidb_expr::expression_errors::ERR_FUNCTIONS_NOOP_IMPL
                        .code()
                        .value() as u16,
                    warning.message(),
                );
            }
        }
        Ok(())
    }
}
