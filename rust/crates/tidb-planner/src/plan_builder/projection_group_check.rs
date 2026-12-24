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

//! Go buildProjection's new ONLY_FULL_GROUP_BY validation.

use tidb_expr::expression::Expression;
use tidb_expr::simple_expr::extract_columns;
use tidb_intset::FastIntSet;

use super::ProjectionField;
use tidb_planner_core_operator_logicalop::{LogicalPlan, LogicalProjection};
use tidb_planner_core_base::PlanError;

fn contains_any_value(expr: &Expression) -> bool {
    match expr {
        Expression::ScalarFunction(function) => {
            function.func_name.lowercase() == "any_value"
                || function.args.iter().any(contains_any_value)
        }
        _ => false,
    }
}

pub(super) fn check(
    ctx: &dyn tidb_exprctx::Columns,
    projection: &mut LogicalProjection,
    fields: &[ProjectionField],
    order_by_range: Option<(usize, usize)>,
) -> Result<(), PlanError> {
    let plan = LogicalPlan::Projection(Box::new(projection.clone()));
    let fds = plan.extract_fd(ctx);
    if !fds.has_agg_built {
        return Ok(());
    }
    let ungrouped = fds.group_by_cols.equals(&FastIntSet::new([0]));
    let closure = fds.closure_of_strict(&fds.group_by_cols);
    for (offset, expr) in projection.exprs.iter().take(fields.len()).enumerate() {
        let in_order_by = order_by_range.is_some_and(|(from, to)| (from..to).contains(&offset));
        if ungrouped && in_order_by {
            continue;
        }
        let item = match expr {
            Expression::Column(column) => FastIntSet::new([column.unique_id]),
            Expression::ScalarFunction(_) => {
                if contains_any_value(expr) {
                    continue;
                }
                let mut scratch = expr.clone();
                let Some(id) = fds.is_hash_code_registered(scratch.hash_code()) else {
                    // Go skips expressions absent from its registration map.
                    continue;
                };
                FastIntSet::new([id])
            }
            _ => continue,
        };
        if item.subset_of(&fds.constant_cols())
            || item.subset_of(&fds.group_by_cols)
            || item.subset_of(&closure)
        {
            continue;
        }
        let columns = extract_columns(expr);
        let Some(column) = columns
            .iter()
            .find(|column| !FastIntSet::new([column.unique_id]).subset_of(&closure))
            .or_else(|| columns.first())
        else {
            continue;
        };
        let name = plan
            .schema()
            .and_then(|schema| {
                schema
                    .columns
                    .iter()
                    .position(|c| c.unique_id == column.unique_id)
            })
            .and_then(|index| plan.output_names().get(index))
            // Auxiliary ORDER BY fields are hidden from the result, but
            // Go uses their qualified names (including table aliases) here.
            .map(|name| {
                if in_order_by && name.hidden {
                    tidb_datatype::FieldName::new(name.names.clone()).display_name()
                } else {
                    name.display_name()
                }
            })
            .filter(|name| !name.is_empty())
            .unwrap_or_else(|| column.orig_name.clone());
        return Err(if ungrouped {
            PlanError::from(
                tidb_plannererrors::ERR_MIX_OF_GROUP_FUNC_AND_FIELDS
                    .gen_with_stack_by_args(&[(offset + 1).into(), name.as_str().into()]),
            )
        } else {
            PlanError::from(
                tidb_plannererrors::ERR_FIELD_NOT_IN_GROUP_BY.gen_with_stack_by_args(
                    &[(offset + 1).into(), "SELECT list".into(), name.as_str().into()],
                ),
            )
        });
    }
    projection.fd_group_check_complete = true;
    Ok(())
}
