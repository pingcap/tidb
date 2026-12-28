// Copyright 2026 PingCAP, Inc.
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
// http://www.apache.org/licenses/LICENSE-2.0
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Go `buildOrderedList` (`pkg/planner/core/point_get_plan.go`): the SET list
//! of the fast point UPDATE plan (`tryUpdatePointPlan`). The fast plan reads
//! through a bare point plan, so there is no logical read to lower the
//! assignments against: each value is rewritten over the point plan's own
//! schema and cast to its target column.

use std::collections::BTreeMap;

use tidb_ast::Assignment;
use tidb_datatype::{FieldName, FieldType, FieldTypeCode};
use tidb_expr::expression::Expression;
use tidb_expr::schema::Schema;
use tidb_exprctx::Columns;

use tidb_infoschema::table_source::TableSource;
use super::marker::MarkerKind;
use super::update::{assignment_column, assignment_value};
use super::PlanBuilder;
use tidb_planner_core_operator_physicalop::UpdateAssign;

/// Go `buildOrderedList`'s `expression.BuildCastFunction` of an assignment to
/// its target column.
///
/// An unsigned numeric target is left alone: `CAST(-1 AS UNSIGNED)` would
/// wrap where the assignment's `table.CastValue` must decide under the
/// statement's sql_mode. An ENUM or SET target of an integer value casts by
/// member index (`EnumSetAsIntFlag`). The cast folds as Go's
/// `BuildCastFunctionWithCheck` does (not for a JSON target), so a constant
/// assignment converts, and warns, once for the statement.
pub fn cast_point_update_assignment(
    expression: Expression,
    target: &FieldType,
    ctx: &dyn Columns,
) -> Result<Expression, tidb_exprctx::EvalError> {
    let mut cast_to = target.clone();
    let unsigned_numeric = cast_to.has_flag(tidb_datatype::FieldTypeFlags::UNSIGNED)
        && matches!(
            cast_to.eval_type(),
            tidb_datatype::EvalType::Int
                | tidb_datatype::EvalType::Decimal
                | tidb_datatype::EvalType::Real
        );
    if unsigned_numeric {
        return Ok(expression);
    }
    if matches!(cast_to.code(), FieldTypeCode::Enum | FieldTypeCode::Set)
        && expression
            .static_type()
            .is_some_and(|source| source.eval_type() == tidb_datatype::EvalType::Int)
    {
        cast_to.add_flags(tidb_datatype::FieldTypeFlags::ENUM_SET_AS_INT);
    }
    Ok(tidb_expr::wrap_cast::build_cast_function(
        &tidb_expr::wrap_cast::ColumnsBuildContext(ctx),
        expression,
        cast_to,
    )?)
}

impl<S: TableSource, C: Columns> PlanBuilder<'_, S, C> {
    /// Go `buildOrderedList`: the assignments of a fast point UPDATE over its
    /// point plan's row, the table's columns in order and then the hidden
    /// handle, which Go's names leave out. `None`, Go's nil list, for one
    /// that does not resolve there: the statement has no fast plan.
    pub fn build_ordered_list(
        &self,
        schema: &Schema,
        names: &[FieldName],
        list: &[Assignment],
    ) -> Option<(Vec<UpdateAssign>, Vec<Option<Expression>>)> {
        let stored = schema
            .columns
            .iter()
            .take_while(|column| column.id != tidb_model::column::EXTRA_HANDLE_ID)
            .count();
        let names = &names[..stored];
        let mut markers = BTreeMap::new();
        markers.insert(MarkerKind::Column, schema.columns.clone());
        let mut assigns = Vec::with_capacity(list.len());
        let mut expressions = Vec::with_capacity(list.len());
        for (expr, assignment) in list.iter().enumerate() {
            let column = tidb_expr::find_field_name(names, &assignment_column(assignment).ok()?).ok()??;
            // Go `rewriteAstExprWithPlanCtx` inits a `LogicalTableDual`.
            self.plan_ids.alloc();
            let rewritten = self
                .rewrite_scalar(&Self::clause_scratch(&assignment_value(assignment)), schema, names, &markers)
                .ok()?;
            super::check_not_multi_column_row(&rewritten).ok()?;
            let target = schema.columns[column].ret_type.as_deref()?;
            let mut expression = cast_point_update_assignment(rewritten, target, self.ctx).ok()?;
            tidb_expr::simple_expr::resolve_indices_in_place(&mut expression, schema).ok()?;
            assigns.push(UpdateAssign { table: 0, column, expr });
            expressions.push(Some(expression));
        }
        Some((assigns, expressions))
    }
}
